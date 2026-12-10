"""Monitoring horaire : gold.predictions -> gold.monitoring_hourly (T1.8, §2.4 « Monitoring horaire »).

Une ligne par heure × zone de départ × version de modèle, plus la zone 0 (toutes zones) :
  - n_trips, n_with_actual, coverage = n_with_actual / n_trips ;
  - mae, rmse sur les trajets dont la durée réelle est connue (null s'il n'y en a aucun) ;
  - psi : dérive de la durée réelle par rapport à la référence de la période d'entraînement
    du modèle (ml/monitoring/psi.py ; null si moins de 30 durées connues dans la fenêtre) ;
  - risk_score : probabilité du modèle 2 (version en production de `degradation_lr`, T2.6) que la MAE
    dépasse le seuil l'heure suivante ; null tant qu'aucun modèle 2 n'est enregistré ;
  - alert (D-06, validé par M et S le 10/12/2026, définition du §2.3) :
      (au moins 30 durées connues dans l'heure ET mae > seuil MAE)
      OU (au moins 200 durées connues sur les 24 h glissantes ET |biais 24 h| > 2 min)
    et toujours false si l'heure n'a aucune durée connue (mae null, contrat §2.3) ;
    avec biais = moyenne de (prédit − réel). La MAE seule ne voit pas une dérive où les erreurs
    changent de sens sans grossir (péage du 05/01/2025 : MAE en baisse, biais −2 → +2,7 min) ;
    le minimum de volume écarte les cases à 1–2 trajets (40 % d'alertes sans lui). Le PSI reste
    une colonne d'information : sur 30 à 100 trajets il est gonflé par le hasard de l'échantillon.
Seuil MAE : `--threshold`, sinon MAE de test de la version × MAE_THRESHOLD_FACTOR (1,3).

Écriture par MERGE sur (window_start, pu_zone_id, model_version) : relancer ne double rien,
et une fenêtre recalculée (nouvelles durées réelles arrivées) est mise à jour.

Lancement (conteneur Spark) :
    spark-submit ml/monitoring/compute_monitoring.py [--source sample] [--since 2025-01-01]
"""

from __future__ import annotations

import argparse
import sys
import time
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ml.data import delta_exists, log, merge_into, output_path, resolve_source, verify_table
from ml.monitoring.psi import ARTIFACT, hour_bucket, load_reference, psi_by_group
from ml.model_versions import sync_model_versions
from ml.monitoring.risk_features import build_features
from ml.registry import CLASSIFIER_MODEL, download, has_model, load_spark_model, resolve_model, run_metric, setup_mlflow
from spark.common.contracts import ALL_ZONES, check_schema
from spark.common.session import get_spark

SOURCE_TABLE, TABLE = "gold.predictions", "gold.monitoring_hourly"
#: Règle d'alerte D-06 (voir l'en-tête).
ALERT_MIN_TRIPS = 30            # durées connues minimales dans l'heure pour juger la MAE
BIAS_THRESHOLD_MIN = 2.0        # |biais moyen| au-delà duquel le modèle est systématiquement décalé
BIAS_WINDOW_HOURS = 24          # biais mesuré sur les 24 dernières heures (dérive soutenue)
BIAS_MIN_TRIPS_WINDOW = 200     # durées connues minimales sur la fenêtre de 24 h
KEYS = ["window_start", "pu_zone_id", "model_version"]
MAE_THRESHOLD_FACTOR = 1.3     # seuil MAE = MAE de test de la version × 1,3 (D-06)


def monitor_version(preds: DataFrame, version: str, threshold: float | None, mlflow) -> DataFrame:
    spark = preds.sparkSession
    ref = resolve_model(mlflow, version)
    if threshold is None:
        mae_test = run_metric(mlflow, ref.run_id, "mae_test")
        if mae_test is None:
            raise RuntimeError(f"{version} : pas de métrique mae_test dans le run, passer --threshold")
        threshold = mae_test * MAE_THRESHOLD_FACTOR
    try:
        reference = load_reference(spark, download(mlflow, ref.run_id, ARTIFACT))
    except Exception as e:  # artefact absent : modèle entraîné avant psi.py
        raise RuntimeError(
            f"{version} : pas d'artefact {ARTIFACT} dans le run {ref.run_id}. Le créer avec "
            f"`spark-submit ml/monitoring/psi.py --model-version {version} --source <données d'entraînement>`"
        ) from e
    log("compute_monitoring", f"{version} · alerte : MAE > {threshold:.3f} min (≥ {ALERT_MIN_TRIPS} durées) "
        f"ou |biais {BIAS_WINDOW_HOURS} h| > {BIAS_THRESHOLD_MIN} min (≥ {BIAS_MIN_TRIPS_WINDOW} durées)")

    p = preds.filter(F.col("model_version") == version).withColumn("window_start", F.date_trunc("hour", "pickup_ts"))
    # Zone 0 = toutes zones confondues : on duplique chaque trajet avec pu_zone_id = 0.
    both = p.unionByName(p.withColumn("pu_zone_id", F.lit(ALL_ZONES).cast("int")))
    both = both.withColumn("hour_bucket", hour_bucket(F.col("window_start"))).cache()

    err2 = F.col("abs_error_min") * F.col("abs_error_min")
    agg = both.groupBy(*KEYS).agg(
        F.count("*").alias("n_trips"),
        F.count("actual_min").alias("n_with_actual"),
        F.avg("abs_error_min").alias("mae"),
        F.sqrt(F.avg(err2)).alias("rmse"),
        F.sum(F.col("predicted_min") - F.col("actual_min")).alias("sum_err"),
    )
    # Biais glissant : sommes sur les BIAS_WINDOW_HOURS dernières heures de la même zone et version.
    w = Window.partitionBy("pu_zone_id", "model_version").orderBy(F.col("window_start").cast("long")) \
        .rangeBetween(-(BIAS_WINDOW_HOURS - 1) * 3600, 0)
    agg = (agg.withColumn("n_window", F.sum("n_with_actual").over(w))
              .withColumn("bias_window", F.sum("sum_err").over(w) / F.col("n_window")))
    mae_alert = (F.col("n_with_actual") >= ALERT_MIN_TRIPS) & (F.col("mae") > F.lit(threshold))
    # Heure sans durée connue (mae null) : jamais en alerte (contrat §2.3, T0.2), même si le biais 24 h dérive.
    bias_alert = ((F.col("n_with_actual") > 0) & (F.col("n_window") >= BIAS_MIN_TRIPS_WINDOW)
                  & (F.abs("bias_window") > F.lit(BIAS_THRESHOLD_MIN)))
    psi = psi_by_group(both, "actual_min", KEYS, reference)
    return (
        agg.join(psi, KEYS, "left")
        .select(
            "window_start",
            F.col("pu_zone_id").cast("int"),
            "model_version",
            F.col("n_trips").cast("long"),
            F.col("n_with_actual").cast("long"),
            (F.col("n_with_actual") / F.col("n_trips")).cast("double").alias("coverage"),
            F.col("mae").cast("double"),
            F.col("rmse").cast("double"),
            F.col("psi").cast("double"),
            F.lit(None).cast("double").alias("risk_score"),
            (F.coalesce(mae_alert, F.lit(False)) | F.coalesce(bias_alert, F.lit(False))).alias("alert"),
        )
    )


def add_risk_scores(spark, mlflow, path: str, since: str | None) -> None:
    """Remplit risk_score avec le modèle 2 (s'il existe) : features calculées sur la table écrite,
    avec 24 h d'historique avant `since` pour les moyennes glissantes, puis MERGE."""
    from pyspark.ml.functions import vector_to_array

    if not has_model(mlflow, CLASSIFIER_MODEL):
        log("compute_monitoring", f"pas de modèle {CLASSIFIER_MODEL} dans le registre : risk_score reste null")
        return
    ref = resolve_model(mlflow, None, CLASSIFIER_MODEL)
    model = load_spark_model(mlflow, ref)
    table = spark.read.format("delta").load(path)
    if since:
        table = table.filter(F.col("window_start") >= F.lit(since).cast("timestamp") - F.expr("INTERVAL 1 DAY"))
    feats = build_features(table, threshold=0.0, with_label=False)  # seuil inutile sans cible
    scored = model.transform(feats).withColumn("risk_score", vector_to_array("probability")[1].cast("double"))
    if since:
        scored = scored.filter(F.col("window_start") >= F.lit(since).cast("timestamp"))
    merge_into(spark, scored, TABLE, path, keys=KEYS)
    log("compute_monitoring", f"risk_score rempli avec {ref.model_version}")


def main() -> int:
    p = argparse.ArgumentParser(description="Monitoring horaire -> gold.monitoring_hourly")
    p.add_argument("--source", choices=["auto", "silver", "sample", "raw_all"], default="auto",
                   help="auto : tables réelles si gold.predictions existe, sinon celles de l'échantillon ; "
                        "raw_all : historique de développement (lakehouse/dev/)")
    p.add_argument("--since", help="ne recalcule que les fenêtres à partir de ce jour (AAAA-MM-JJ)")
    p.add_argument("--threshold", type=float, help="seuil de MAE en minutes (D-06) ; défaut : mae_test × 1,3")
    args = p.parse_args()
    t0 = time.time()

    spark = get_spark("compute_monitoring")
    spark.sparkContext.setLogLevel("WARN")
    mlflow = setup_mlflow()

    source = args.source
    if source == "auto":
        source = "silver" if delta_exists(output_path(SOURCE_TABLE, "silver")) else resolve_source("sample")
    src = output_path(SOURCE_TABLE, source)
    if not delta_exists(src):
        raise FileNotFoundError(f"{SOURCE_TABLE} absente : {src} (lancer ml/scoring/score_batch.py)")
    preds = check_schema(spark.read.format("delta").load(src), SOURCE_TABLE)
    if args.since:
        # 24 h de plus en lecture : le biais glissant des premières heures recalculées doit être complet.
        since = F.lit(args.since).cast("timestamp")
        preds = preds.filter(F.col("pickup_ts") >= since - F.expr(f"INTERVAL {BIAS_WINDOW_HOURS} HOURS"))
    versions = sorted(r.model_version for r in preds.select("model_version").distinct().collect())
    log("compute_monitoring", f"source={source} ({src}) · versions {versions}")
    if not versions:
        log("compute_monitoring", "aucune prédiction à surveiller : rien à écrire")
        return 0

    hourly = reduce(DataFrame.unionByName, [monitor_version(preds, v, args.threshold, mlflow) for v in versions])
    if args.since:
        hourly = hourly.filter(F.col("window_start") >= F.lit(args.since).cast("timestamp"))
    hourly = check_schema(hourly.cache(), TABLE, check_nulls=True)

    out = output_path(TABLE, source)
    merge_into(spark, hourly, TABLE, out, keys=KEYS)
    add_risk_scores(spark, mlflow, out, args.since)
    sync_model_versions(spark, mlflow, source)

    s = hourly.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("alert").cast("int")).alias("alerts"),
        F.sum((F.col("psi").isNotNull()).cast("int")).alias("with_psi"),
    ).first()
    log("compute_monitoring", f"{s.rows} lignes calculées · {s.alerts} en alerte · {s.with_psi} avec PSI")
    z0 = hourly.filter(F.col("pu_zone_id") == ALL_ZONES).agg(
        F.count("*").alias("h"), F.avg("mae").alias("mae"), F.max("mae").alias("mae_max"),
        F.avg("psi").alias("psi"), F.max("psi").alias("psi_max"), F.sum(F.col("alert").cast("int")).alias("alerts"),
    ).first()
    f3 = lambda x: "—" if x is None else f"{x:.3f}"  # noqa: E731
    log("compute_monitoring", f"zone 0 (toutes zones) : {z0.h} heures · MAE moyenne {f3(z0.mae)} (max {f3(z0.mae_max)})"
        f" · PSI moyen {f3(z0.psi)} (max {f3(z0.psi_max)}) · {z0.alerts} heures en alerte")
    total = verify_table(spark, TABLE, out, keys=KEYS)
    log("compute_monitoring", f"MERGE dans {out} : {total} lignes au total · OK : check_schema('{TABLE}') passe, "
        f"sans null interdit ni doublon · {time.time() - t0:.0f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
