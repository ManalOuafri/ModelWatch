"""Features et cible du modèle 2 : risque de dégradation l'heure suivante (T2.6, D-03).

Une ligne = une fenêtre d'1 h par zone de départ (zone 0 = toutes zones) et par version du
modèle 1, lue dans gold.monitoring_hourly. Tout est connu à la fin de l'heure t :
  - état de l'heure t : MAE, RMSE, PSI, volume, couverture (part des durées connues),
    valeurs manquantes (MAE ou PSI absents), alerte en cours ;
  - historique de la même zone : MAE 1 h et 2 h avant, moyennes sur 3 h et 24 h, PSI moyen
    sur 3 h, volume relatif à la moyenne des 24 h ;
  - calendrier de l'heure t + 1 : heure (sin/cos), week-end.
Cible : 1 si la MAE de l'heure t + 1, même zone, dépasse le seuil (D-06) ; null (ligne
exclue de l'apprentissage et de l'évaluation) si l'heure t + 1 a moins de MIN_TRIPS_LABEL
durées connues : une MAE sur 1 ou 2 trajets n'est pas une dégradation du modèle.

Règle de référence (comparaison exigée par T2.6) : « MAE > seuil maintenant => MAE > seuil l'heure
suivante ». Depuis D-06, la colonne `alert` inclut aussi le biais sur 24 h : elle reste une feature
(alert_now) mais n'est plus la règle, qui doit prédire la même cible que le modèle.
"""

from __future__ import annotations

import math

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from spark.common.contracts import ALL_ZONES

#: Durées connues minimales dans l'heure suivante pour que la cible soit définie
#: (même seuil que le masquage des dashboards, §0 RGPD).
MIN_TRIPS_LABEL = 10

LABEL = "label"
RULE_PREDICTION = "rule_prediction"  # MAE > seuil maintenant => MAE > seuil l'heure suivante
RULE_SCORE = "rule_score"            # MAE de l'heure courante, score continu de la règle (PR-AUC)

FEATURE_COLUMNS: list[str] = [
    "mae_f",
    "mae_missing",
    "rmse_f",
    "psi_f",
    "psi_missing",
    "log_n_trips",
    "coverage",
    "alert_now",
    "mae_lag1",
    "mae_lag2",
    "mae_mean_3h",
    "mae_mean_24h",
    "psi_mean_3h",
    "volume_vs_24h",
    "next_hour_sin",
    "next_hour_cos",
    "next_is_weekend",
    "is_all_zones",
]

_KEYS = ["pu_zone_id", "model_version"]
_HOUR = 3600


def _window(lo_hours: int, hi_hours: int) -> Window:
    """Fenêtre glissante sur [t + lo, t + hi] heures, même zone et même version (heures manquantes tolérées)."""
    return Window.partitionBy(*_KEYS).orderBy("_ts").rangeBetween(lo_hours * _HOUR, hi_hours * _HOUR)


def build_features(hourly: DataFrame, threshold: float, with_label: bool = True) -> DataFrame:
    """Ajoute FEATURE_COLUMNS (+ LABEL et la règle si with_label) aux lignes de gold.monitoring_hourly."""
    df = hourly.withColumn("_ts", F.col("window_start").cast("long"))
    mean = lambda c, lo, hi: F.avg(c).over(_window(lo, hi))  # noqa: E731
    at = lambda c, h: F.first(c, ignorenulls=True).over(_window(h, h))  # noqa: E731

    df = (
        df.withColumn("mae_mean_24h", mean("mae", -23, 0))
        .withColumn("mae_mean_3h", mean("mae", -2, 0))
        .withColumn("psi_mean_3h_raw", mean("psi", -2, 0))
        .withColumn("n_mean_24h", mean("n_trips", -23, 0))
        .withColumn("mae_lag1_raw", at("mae", -1))
        .withColumn("mae_lag2_raw", at("mae", -2))
    )
    # MAE absente (aucune durée connue) : on reprend la moyenne récente de la zone, puis 0.
    fallback: Column = F.coalesce(F.col("mae_mean_24h"), F.lit(0.0))
    next_hour = (F.hour("window_start") + 1) % 24
    next_dow = F.dayofweek(F.col("window_start") + F.expr("INTERVAL 1 HOUR"))
    df = (
        df.withColumn("mae_f", F.coalesce(F.col("mae"), fallback))
        .withColumn("mae_missing", F.col("mae").isNull().cast("double"))
        .withColumn("rmse_f", F.coalesce(F.col("rmse"), F.col("mae_f")))
        .withColumn("psi_f", F.coalesce(F.col("psi"), F.col("psi_mean_3h_raw"), F.lit(0.0)))
        .withColumn("psi_missing", F.col("psi").isNull().cast("double"))
        .withColumn("log_n_trips", F.log1p(F.col("n_trips").cast("double")))
        .withColumn("alert_now", F.col("alert").cast("double"))
        .withColumn("mae_lag1", F.coalesce(F.col("mae_lag1_raw"), F.col("mae_f")))
        .withColumn("mae_lag2", F.coalesce(F.col("mae_lag2_raw"), F.col("mae_lag1")))
        .withColumn("mae_mean_3h", F.coalesce(F.col("mae_mean_3h"), F.col("mae_f")))
        .withColumn("mae_mean_24h", F.coalesce(F.col("mae_mean_24h"), F.col("mae_f")))
        .withColumn("psi_mean_3h", F.coalesce(F.col("psi_mean_3h_raw"), F.col("psi_f")))
        .withColumn("volume_vs_24h", F.col("n_trips") / F.col("n_mean_24h"))
        .withColumn("next_hour_sin", F.sin(next_hour * (2 * math.pi / 24)))
        .withColumn("next_hour_cos", F.cos(next_hour * (2 * math.pi / 24)))
        .withColumn("next_is_weekend", next_dow.isin(1, 7).cast("double"))
        .withColumn("is_all_zones", (F.col("pu_zone_id") == ALL_ZONES).cast("double"))
    )
    if with_label:
        nxt = hourly.select(
            *_KEYS,
            (F.col("window_start").cast("long") - _HOUR).alias("_ts"),
            F.col("mae").alias("next_mae"),
            F.col("n_with_actual").alias("next_n"),
        )
        df = (
            df.join(nxt, [*_KEYS, "_ts"], "left")
            .withColumn(
                LABEL,
                F.when(F.col("next_n") >= MIN_TRIPS_LABEL, (F.col("next_mae") > F.lit(threshold)).cast("double")),
            )
            .withColumn(RULE_PREDICTION, F.coalesce(F.col("mae") > F.lit(threshold), F.lit(False)).cast("double"))
            .withColumn(RULE_SCORE, F.col("mae_f"))
        )
    keep = [c for c in hourly.columns] + FEATURE_COLUMNS
    if with_label:
        keep += [LABEL, RULE_PREDICTION, RULE_SCORE]
    return df.select(*dict.fromkeys(keep))
