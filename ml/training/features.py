"""Features du modèle 1 (D-05), communes à l'entraînement (T1.7) et au scoring (T1.8, T2.4).

Toutes les features sont connues au départ du trajet. Les agrégats (médianes par paire
de zones, par zone, par paire × tranche horaire) sont appris sur la période
d'entraînement uniquement (`fit_stats`), sauvegardés avec le modèle dans MLflow
(`save_stats`), puis réappliqués tels quels à la validation, au test et au scoring
(`load_stats`, `add_features`) : aucune information future n'entre dans le modèle.

Pas d'UDF Python : tout est en fonctions Spark, donc rien à envoyer aux exécuteurs.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

LABEL = "duration_min"
PREDICTION = "prediction"

#: Nombre minimal de trajets d'entraînement pour faire confiance à une médiane de groupe ;
#: en dessous, repli sur un groupe plus large (paire -> zone de départ -> global).
MIN_GROUP_TRIPS = 30

#: Taille des tranches horaires pour l'agrégat paire × heure (24 h / 3 = 8 tranches).
HOUR_BUCKET_SIZE = 3

#: Jours fériés et veilles à fort effet sur le trafic (oct. 2024 – fév. 2025, période du projet).
HOLIDAYS: tuple[date, ...] = (
    date(2024, 10, 14),  # Columbus Day
    date(2024, 11, 5),   # Election Day (NY)
    date(2024, 11, 11),  # Veterans Day
    date(2024, 11, 28),  # Thanksgiving
    date(2024, 11, 29),  # lendemain de Thanksgiving
    date(2024, 12, 24),
    date(2024, 12, 25),
    date(2024, 12, 31),
    date(2025, 1, 1),
    date(2025, 1, 20),   # Martin Luther King Jr. Day
    date(2025, 2, 17),   # Presidents' Day
)

#: Colonnes données au modèle, dans l'ordre du VectorAssembler.
FEATURE_COLUMNS: list[str] = [
    "hour",
    "dow",
    "is_weekend",
    "is_holiday",
    "passenger_count_f",
    "vendor_id_f",
    "pair_median_min",
    "pair_hour_median_min",
    "pair_median_dist_mi",
    "pair_log_count",
    "pu_median_min",
    "do_median_min",
]

#: La baseline de T1.7 est la médiane par paire de zones (avec le même repli que la feature).
BASELINE_COLUMN = "pair_median_min"

PAIR = ["pu_zone_id", "do_zone_id"]


# ---------------------------------------------------------------------------
# 1. Features de calendrier et de trajet (sans apprentissage)
# ---------------------------------------------------------------------------


def add_base_features(df: DataFrame) -> DataFrame:
    """Ajoute les features qui ne demandent aucun apprentissage. Entrée : colonnes de silver.trips."""
    holidays = [F.lit(d) for d in HOLIDAYS]
    return (
        df.withColumn("hour", F.hour("pickup_ts"))
        .withColumn("dow", F.dayofweek("pickup_ts"))  # 1 = dimanche ... 7 = samedi
        .withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
        .withColumn("is_holiday", F.to_date("pickup_ts").isin(*holidays).cast("int"))
        .withColumn("hour_bucket", (F.col("hour") / HOUR_BUCKET_SIZE).cast("int"))
        # null, 0 et > 6 = inconnu (D-05) ; -1 reste ordonné à part pour les arbres.
        .withColumn(
            "passenger_count_f",
            F.when(F.col("passenger_count").between(1, 6), F.col("passenger_count")).otherwise(-1),
        )
        .withColumn("vendor_id_f", F.coalesce(F.col("vendor_id"), F.lit(-1)))
    )


# ---------------------------------------------------------------------------
# 2. Agrégats appris sur l'entraînement
# ---------------------------------------------------------------------------


@dataclass
class FeatureStats:
    """Agrégats appris sur la période d'entraînement (petites tables, quelques dizaines de milliers de lignes)."""

    pair: DataFrame       # pu, do -> pair_n, pair_med, pair_dist
    pair_hour: DataFrame  # pu, do, hour_bucket -> ph_n, ph_med
    pu: DataFrame         # pu_zone_id -> pu_n, pu_med
    do: DataFrame         # do_zone_id -> do_n, do_med
    global_median_min: float
    global_median_dist_mi: float


def fit_stats(train: DataFrame) -> FeatureStats:
    """Calcule les agrégats sur `train` (lignes Silver de la période d'entraînement, avec add_base_features)."""
    med = lambda c: F.percentile_approx(c, 0.5, 1000)  # noqa: E731
    pair = train.groupBy(*PAIR).agg(
        F.count("*").alias("pair_n"), med(LABEL).alias("pair_med"), med("trip_distance_mi").alias("pair_dist")
    )
    pair_hour = train.groupBy(*PAIR, "hour_bucket").agg(F.count("*").alias("ph_n"), med(LABEL).alias("ph_med"))
    pu = train.groupBy("pu_zone_id").agg(F.count("*").alias("pu_n"), med(LABEL).alias("pu_med"))
    do = train.groupBy("do_zone_id").agg(F.count("*").alias("do_n"), med(LABEL).alias("do_med"))
    g = train.agg(med(LABEL).alias("m"), med("trip_distance_mi").alias("d")).first()
    return FeatureStats(pair, pair_hour, pu, do, float(g.m), float(g.d))


def add_features(df: DataFrame, stats: FeatureStats) -> DataFrame:
    """Ajoute toutes les colonnes de FEATURE_COLUMNS à des lignes Silver (avec ou sans durée connue)."""
    trusted = lambda n, v: F.when(F.col(n) >= MIN_GROUP_TRIPS, F.col(v))  # noqa: E731
    gm, gd = F.lit(stats.global_median_min), F.lit(stats.global_median_dist_mi)
    out = (
        add_base_features(df)
        .join(F.broadcast(stats.pair), PAIR, "left")
        .join(F.broadcast(stats.pair_hour), [*PAIR, "hour_bucket"], "left")
        .join(F.broadcast(stats.pu), "pu_zone_id", "left")
        .join(F.broadcast(stats.do), "do_zone_id", "left")
        .withColumn("pu_median_min", F.coalesce(trusted("pu_n", "pu_med"), gm))
        .withColumn("do_median_min", F.coalesce(trusted("do_n", "do_med"), gm))
        .withColumn("pair_median_min", F.coalesce(trusted("pair_n", "pair_med"), F.col("pu_median_min")))
        .withColumn("pair_hour_median_min", F.coalesce(trusted("ph_n", "ph_med"), F.col("pair_median_min")))
        .withColumn("pair_median_dist_mi", F.coalesce(trusted("pair_n", "pair_dist"), gd))
        .withColumn("pair_log_count", F.log1p(F.coalesce(F.col("pair_n"), F.lit(0)).cast("double")))
    )
    return out.drop("pair_n", "pair_med", "pair_dist", "ph_n", "ph_med", "pu_n", "pu_med", "do_n", "do_med")


# ---------------------------------------------------------------------------
# 3. Sauvegarde / rechargement avec le modèle (artefact MLflow `feature_stats/`)
# ---------------------------------------------------------------------------

_TABLES = ("pair", "pair_hour", "pu", "do")
_GLOBALS_FILE = "globals.json"


def save_stats(stats: FeatureStats, directory: str) -> None:
    """Écrit les agrégats en Parquet (via pandas : petites tables, un seul fichier chacune)."""
    os.makedirs(directory, exist_ok=True)
    for name in _TABLES:
        getattr(stats, name).toPandas().to_parquet(os.path.join(directory, f"{name}.parquet"), index=False)
    with open(os.path.join(directory, _GLOBALS_FILE), "w", encoding="utf-8") as f:
        json.dump(
            {
                "global_median_min": stats.global_median_min,
                "global_median_dist_mi": stats.global_median_dist_mi,
                "min_group_trips": MIN_GROUP_TRIPS,
                "hour_bucket_size": HOUR_BUCKET_SIZE,
                "feature_columns": FEATURE_COLUMNS,
            },
            f,
            indent=2,
        )


def load_stats(spark: SparkSession, directory: str) -> FeatureStats:
    """Relit les agrégats écrits par save_stats (le scoring les télécharge depuis le run MLflow)."""
    import pandas as pd

    with open(os.path.join(directory, _GLOBALS_FILE), encoding="utf-8") as f:
        g = json.load(f)
    if g["feature_columns"] != FEATURE_COLUMNS:
        raise ValueError("feature_stats incompatibles avec ce code : FEATURE_COLUMNS a changé depuis l'entraînement")
    tables = {
        name: spark.createDataFrame(pd.read_parquet(os.path.join(directory, f"{name}.parquet")))
        for name in _TABLES
    }
    return FeatureStats(**tables, global_median_min=g["global_median_min"],
                        global_median_dist_mi=g["global_median_dist_mi"])
