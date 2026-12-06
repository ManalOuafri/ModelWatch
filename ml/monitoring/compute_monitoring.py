"""Monitoring horaire : gold.predictions -> gold.monitoring_hourly (T1.8, §2.4 « Monitoring horaire »).

Une ligne par heure × zone de départ × version de modèle, plus la zone 0 (toutes zones) :
  - n_trips, n_with_actual, coverage = n_with_actual / n_trips ;
  - mae, rmse sur les trajets dont la durée réelle est connue (null s'il n'y en a aucun) ;
  - psi : dérive de la durée réelle par rapport à la référence de la période d'entraînement
    du modèle (ml/monitoring/psi.py ; null si moins de 30 durées connues dans la fenêtre) ;
  - risk_score : probabilité du modèle 2, null tant qu'il n'existe pas (T2.6) ;
  - alert = mae > seuil, false si mae est null (§2.3).
Seuil : `--threshold`, sinon provisoire = MAE de test de la version × 1,3 (D-06, fixé en T3.3).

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

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.data import delta_exists, log, merge_into, output_path, resolve_source, verify_table
from ml.monitoring.psi import ARTIFACT, hour_bucket, load_reference, psi_by_group
from ml.registry import download, resolve_model, run_metric, setup_mlflow
from spark.common.contracts import ALL_ZONES, check_schema
from spark.common.session import get_spark

SOURCE_TABLE, TABLE = "gold.predictions", "gold.monitoring_hourly"
KEYS = ["window_start", "pu_zone_id", "model_version"]
PROVISIONAL_THRESHOLD_FACTOR = 1.3


def monitor_version(preds: DataFrame, version: str, threshold: float | None, mlflow) -> DataFrame:
    spark = preds.sparkSession
    ref = resolve_model(mlflow, version)
    if threshold is None:
        mae_test = run_metric(mlflow, ref.run_id, "mae_test")
        if mae_test is None:
            raise RuntimeError(f"{version} : pas de métrique mae_test dans le run, passer --threshold")
        threshold = mae_test * PROVISIONAL_THRESHOLD_FACTOR
    try:
        reference = load_reference(spark, download(mlflow, ref.run_id, ARTIFACT))
    except Exception as e:  # artefact absent : modèle entraîné avant psi.py
        raise RuntimeError(
            f"{version} : pas d'artefact {ARTIFACT} dans le run {ref.run_id}. Le créer avec "
            f"`spark-submit ml/monitoring/psi.py --model-version {version} --source <données d'entraînement>`"
        ) from e
    log("compute_monitoring", f"{version} · seuil d'alerte MAE > {threshold:.3f} min")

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
    )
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
            F.coalesce(F.col("mae") > F.lit(threshold), F.lit(False)).alias("alert"),
        )
    )


def main() -> int:
    p = argparse.ArgumentParser(description="Monitoring horaire -> gold.monitoring_hourly")
    p.add_argument("--source", choices=["auto", "silver", "sample"], default="auto",
                   help="auto : tables réelles si gold.predictions existe, sinon celles de l'échantillon")
    p.add_argument("--since", help="ne recalcule que les fenêtres à partir de ce jour (AAAA-MM-JJ)")
    p.add_argument("--threshold", type=float, help="seuil de MAE en minutes (D-06) ; défaut provisoire : mae_test × 1,3")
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
        preds = preds.filter(F.col("pickup_ts") >= F.lit(args.since).cast("timestamp"))
    versions = sorted(r.model_version for r in preds.select("model_version").distinct().collect())
    log("compute_monitoring", f"source={source} ({src}) · versions {versions}")
    if not versions:
        log("compute_monitoring", "aucune prédiction à surveiller : rien à écrire")
        return 0

    hourly = reduce(DataFrame.unionByName, [monitor_version(preds, v, args.threshold, mlflow) for v in versions])
    hourly = check_schema(hourly.cache(), TABLE, check_nulls=True)

    out = output_path(TABLE, source)
    merge_into(spark, hourly, TABLE, out, keys=KEYS)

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
