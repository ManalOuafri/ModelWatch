"""Scoring batch du modèle 1 -> gold.predictions (T1.8).

Charge une version du registre MLflow (`duration_gbt-v<n>`, défaut : la dernière), recalcule
les features avec les agrégats sauvegardés à l'entraînement (artefact `feature_stats/`),
note les trajets et écrit `gold.predictions` au format du contrat (§2.3).

  - predicted_min est borné à [1, 180] min, l'intervalle des durées valides de Silver ;
  - en batch la durée réelle est connue : actual_min = duration_min, abs_error_min = |écart| ;
  - écriture par MERGE sur (trip_id, model_version) : relancer ne double rien ;
  - depuis l'échantillon, la table va dans lakehouse/sample/gold_predictions (ml/data.py).
Le scoring continu des trajets 2025 est fait par ml/scoring/score_stream.py (T2.4).

Lancement (conteneur Spark) :
    spark-submit ml/scoring/score_batch.py [--source sample] [--model-version duration_gbt-v1]
"""

from __future__ import annotations

import argparse
import sys
import time

from pyspark.sql import functions as F

from ml.data import SOURCES, load_trips, log, merge_into, output_path, verify_table
from ml.registry import download, load_spark_model, resolve_model, setup_mlflow
from ml.training.features import LABEL, PREDICTION, add_features, load_stats
from spark.common.contracts import check_schema
from spark.common.session import get_spark

TABLE = "gold.predictions"
MIN_PREDICTION, MAX_PREDICTION = 1.0, 180.0


def main() -> int:
    p = argparse.ArgumentParser(description="Scoring batch du modèle 1 -> gold.predictions")
    p.add_argument("--source", choices=[s for s in SOURCES if s != "raw"], default="auto")
    p.add_argument("--model-version", help="ex. duration_gbt-v1 ; défaut : dernière version du registre")
    p.add_argument("--start", help="premier jour de départ noté (AAAA-MM-JJ, inclus)")
    p.add_argument("--end", help="dernier jour de départ noté (AAAA-MM-JJ, inclus)")
    args = p.parse_args()
    t0 = time.time()

    spark = get_spark("score_batch")
    spark.sparkContext.setLogLevel("WARN")
    mlflow = setup_mlflow()

    trips, source, path = load_trips(spark, args.source)
    if args.start:
        trips = trips.filter(F.col("pickup_date") >= F.lit(args.start))
    if args.end:
        trips = trips.filter(F.col("pickup_date") <= F.lit(args.end))
    ref = resolve_model(mlflow, args.model_version)
    log("score_batch", f"source={source} ({path}) · modèle {ref.model_version} (run {ref.run_id})")

    stats = load_stats(spark, download(mlflow, ref.run_id, "feature_stats"))
    model = load_spark_model(mlflow, ref)

    predicted = F.least(F.greatest(F.col(PREDICTION), F.lit(MIN_PREDICTION)), F.lit(MAX_PREDICTION))
    preds = (
        model.transform(add_features(trips, stats))
        .select(
            "trip_id",
            F.lit(ref.model_version).alias("model_version"),
            "pickup_ts",
            "pu_zone_id",
            "do_zone_id",
            predicted.alias("predicted_min"),
            F.col(LABEL).alias("actual_min"),
            F.abs(predicted - F.col(LABEL)).alias("abs_error_min"),
            F.current_timestamp().alias("scored_ts"),
        )
        .cache()
    )
    check_schema(preds, TABLE, check_nulls=True)

    # Dates formatées par Spark (heure de New York) : collectées en datetime, Python les afficherait en UTC.
    ts = lambda c: F.date_format(c, "yyyy-MM-dd HH:mm:ss")  # noqa: E731
    s = preds.agg(F.count("*").alias("n"), F.mean("abs_error_min").alias("mae"),
                  ts(F.min("pickup_ts")).alias("debut"), ts(F.max("pickup_ts")).alias("fin")).first()
    out = output_path(TABLE, source)
    merge_into(spark, preds, TABLE, out, keys=["trip_id", "model_version"])
    total = verify_table(spark, TABLE, out, keys=["trip_id", "model_version"])
    log("score_batch", f"{s.n} trajets notés ({s.debut} → {s.fin}) · MAE {s.mae:.3f} min")
    log("score_batch", f"MERGE dans {out} : {total} lignes · OK : check_schema('{TABLE}') passe, "
        f"sans null interdit ni doublon · {time.time() - t0:.0f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
