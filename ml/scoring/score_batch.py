"""Scoring batch du modèle 1 -> gold.predictions (T1.8).

Charge une version du registre MLflow (`duration_gbt-v<n>`, défaut : celle en production), recalcule
les features avec les agrégats sauvegardés à l'entraînement (artefact `feature_stats/`),
note les trajets et écrit `gold.predictions` au format du contrat (§2.3).

  - predicted_min est borné à [1, 180] min, l'intervalle des durées valides de Silver ;
  - en batch la durée réelle est connue : actual_min = duration_min, abs_error_min = |écart| ;
  - écriture par MERGE sur (trip_id, model_version) : relancer ne double rien ;
  - depuis l'échantillon, la table va dans lakehouse/sample/gold_predictions, depuis les
    Parquet bruts dans lakehouse/dev/gold_predictions (ml/data.py).
Le scoring continu des trajets 2025 est fait par ml/scoring/score_stream.py (T2.4) ; ce script sert
aussi à noter après coup une version candidate sur une période (comparaison avant promotion).

Lancement (conteneur Spark) :
    spark-submit ml/scoring/score_batch.py [--source sample] [--model-version duration_gbt-v1]
"""

from __future__ import annotations

import argparse
import sys
import time

from pyspark.sql import functions as F

from ml.data import SOURCES, load_trips, log, merge_into, output_path, verify_table
from ml.registry import resolve_model, setup_mlflow
from ml.scoring.predict import KEYS, TABLE, load_scorer, predict
from spark.common.contracts import check_schema
from spark.common.session import get_spark


def main() -> int:
    p = argparse.ArgumentParser(description="Scoring batch du modèle 1 -> gold.predictions")
    p.add_argument("--source", choices=SOURCES, default="auto",
                   help="raw / raw_all : Parquet bruts -> historique de développement lakehouse/dev/")
    p.add_argument("--model-version", help="ex. duration_gbt-v1 ; défaut : version en production")
    p.add_argument("--start", help="premier jour de départ noté (AAAA-MM-JJ, inclus)")
    p.add_argument("--end", help="dernier jour de départ noté (AAAA-MM-JJ, inclus)")
    args = p.parse_args()
    t0 = time.time()

    spark = get_spark("score_batch")
    spark.sparkContext.setLogLevel("WARN")
    mlflow = setup_mlflow()

    trips, source, path = load_trips(spark, args.source, args.start, args.end)
    ref = resolve_model(mlflow, args.model_version)
    log("score_batch", f"source={source} ({path}) · modèle {ref.model_version} (run {ref.run_id})")

    preds = predict(trips, load_scorer(spark, mlflow, ref)).cache()
    check_schema(preds, TABLE, check_nulls=True)

    # Dates formatées par Spark (heure de New York) : collectées en datetime, Python les afficherait en UTC.
    ts = lambda c: F.date_format(c, "yyyy-MM-dd HH:mm:ss")  # noqa: E731
    s = preds.agg(F.count("*").alias("n"), F.mean("abs_error_min").alias("mae"),
                  ts(F.min("pickup_ts")).alias("debut"), ts(F.max("pickup_ts")).alias("fin")).first()
    out = output_path(TABLE, source)
    merge_into(spark, preds, TABLE, out, keys=KEYS)
    total = verify_table(spark, TABLE, out, keys=KEYS)
    log("score_batch", f"{s.n} trajets notés ({s.debut} → {s.fin}) · MAE {s.mae:.3f} min")
    log("score_batch", f"MERGE dans {out} : {total} lignes · OK : check_schema('{TABLE}') passe, "
        f"sans null interdit ni doublon · {time.time() - t0:.0f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
