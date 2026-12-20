"""Scoring streaming du modèle 1 : silver.trips (flux Delta) -> gold.predictions (T2.4, §2.4).

Job continu (service Docker, D-07) : lit silver.trips comme un flux Delta, garde les trajets du
chemin speed (`_source = 'stream'`, trajets 2025 rejoués) et écrit leurs prédictions dans
gold.predictions, micro-lot par micro-lot, avec le même code que le batch (ml/scoring/predict.py).

  - Version notée : celle qui porte l'alias `production` du registre, relue à chaque micro-lot.
    Promouvoir une version (`ml/model_versions.py --promote ...`) bascule le scoring sur les
    trajets suivants, sans redémarrer le job. `--extra-version` note en plus une autre version
    (ex. une candidate, pour la comparer en direct avant de la promouvoir).
  - Idempotent : checkpoint Spark + MERGE sur (trip_id, model_version). Un redémarrage reprend
    après le dernier micro-lot validé ; un micro-lot rejoué met à jour les mêmes lignes.
  - Chaque micro-lot passe check_schema(..., check_nulls=True) avant écriture.
  - `skipChangeCommits` : les commits qui modifient Silver (MERGE du batch, compactage) sont ignorés ;
    seuls les ajouts sont lus.
  - La durée réelle est connue dans Silver (un trajet arrive une fois terminé) :
    actual_min = duration_min, comme en batch.

Sources (`--source`) :
  - silver (défaut) : lakehouse/silver/trips -> lakehouse/gold/predictions ;
  - sample : lakehouse/sample/silver_trips -> lakehouse/sample/gold_predictions (test : ses
    trajets sont `batch`, ajouter `--include-batch`).

Lancement (conteneur Spark) :
    spark-submit ml/scoring/score_stream.py                      # continu, micro-lot toutes les 30 s
    spark-submit ml/scoring/score_stream.py --available-now      # ce qui est arrivé, puis s'arrête
Code de sortie ≠ 0 si la requête échoue (le service Docker peut alors la relancer).
"""

from __future__ import annotations

import argparse
import os
import sys
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.data import delta_exists, log as _log, merge_into
from ml.registry import ModelRef, resolve_model, setup_mlflow
from ml.scoring.predict import KEYS, TABLE, Scorer, load_scorer, predict
from spark.common.contracts import check_schema, lakehouse_root, sample_path, table_path
from spark.common.session import get_spark

SOURCE_TABLE = "silver.trips"


def log(msg: str) -> None:
    _log("score_stream", msg)


class VersionCache:
    """Garde les modèles chargés ; relit l'alias `production` à chaque micro-lot."""

    def __init__(self, spark, mlflow, extra: list[str]):
        self.spark, self.mlflow = spark, mlflow
        self.extra = [resolve_model(mlflow, v) for v in extra]
        self.scorers: dict[str, Scorer] = {}
        self.production: str | None = None

    def _get(self, ref: ModelRef) -> Scorer:
        if ref.model_version not in self.scorers:
            self.scorers[ref.model_version] = load_scorer(self.spark, self.mlflow, ref)
            log(f"modèle chargé : {ref.model_version} (run {ref.run_id})")
        return self.scorers[ref.model_version]

    def current(self) -> list[Scorer]:
        prod = resolve_model(self.mlflow)  # alias production, sinon la dernière version
        if prod.model_version != self.production:
            log(f"version en production : {self.production or '—'} → {prod.model_version}")
            self.production = prod.model_version
        refs = [prod] + [r for r in self.extra if r.model_version != prod.model_version]
        return [self._get(r) for r in refs]


def paths(source: str) -> tuple[str, str, str]:
    """(entrée silver.trips, sortie gold.predictions, checkpoint) selon la source."""
    if source == "silver":
        src, out = table_path(SOURCE_TABLE), table_path(TABLE)
    else:
        src, out = sample_path(SOURCE_TABLE), sample_path(TABLE)
    checkpoint = os.path.join(lakehouse_root(), "_checkpoints", f"score_stream_{source}")
    return src, out, checkpoint


def main() -> int:
    p = argparse.ArgumentParser(description="Scoring streaming du modèle 1 -> gold.predictions")
    p.add_argument("--source", choices=["silver", "sample"], default="silver")
    p.add_argument("--trigger-seconds", type=int, default=30, help="intervalle entre micro-lots (défaut 30 s)")
    p.add_argument("--available-now", action="store_true",
                   help="traiter ce qui est déjà arrivé puis s'arrêter (tests, rattrapage)")
    p.add_argument("--max-files", type=int, help="fichiers Delta lus au plus par micro-lot")
    p.add_argument("--include-batch", action="store_true",
                   help="noter aussi les trajets `_source = batch` (test sur l'échantillon)")
    p.add_argument("--extra-version", action="append", default=[],
                   help="version notée en plus de la production (répétable), ex. duration_gbt-v2")
    p.add_argument("--checkpoint", help="dossier de checkpoint ; défaut : lakehouse/_checkpoints/score_stream_<source>")
    args = p.parse_args()

    spark = get_spark("score_stream")
    spark.sparkContext.setLogLevel("WARN")
    mlflow = setup_mlflow()
    src, out, checkpoint = paths(args.source)
    checkpoint = args.checkpoint or checkpoint
    if not delta_exists(src):
        raise FileNotFoundError(f"{SOURCE_TABLE} absente : {src} (Silver streaming pas encore lancé ?)")

    versions = VersionCache(spark, mlflow, args.extra_version)
    versions.current()  # charge le modèle avant le premier micro-lot (erreur immédiate si le registre est vide)

    # Silver est aussi réécrite par le batch (MERGE, compactage) : sans cette option, le flux s'arrête
    # avec « data update » à chaque relance du batch. On ne lit que les ajouts (trajets du flux).
    reader = spark.readStream.format("delta").option("skipChangeCommits", "true")
    if args.max_files:
        reader = reader.option("maxFilesPerTrigger", args.max_files)
    trips = reader.load(src)
    if not args.include_batch:
        trips = trips.filter(F.col("_source") == "stream")

    def score_batch(batch: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        # Silver est dédupliquée ; on le garantit aussi ici (le MERGE refuse deux lignes sur la même clé).
        batch = check_schema(batch, SOURCE_TABLE).dropDuplicates(["trip_id"]).persist()
        try:
            n = batch.count()
            if n == 0:
                return
            for scorer in versions.current():
                preds = check_schema(predict(batch, scorer), TABLE, check_nulls=True).persist()
                s = preds.agg(
                    F.mean("abs_error_min").alias("mae"),
                    F.mean(F.col("predicted_min") - F.col("actual_min")).alias("bias"),
                    F.date_format(F.min("pickup_ts"), "yyyy-MM-dd HH:mm").alias("debut"),
                    F.date_format(F.max("pickup_ts"), "yyyy-MM-dd HH:mm").alias("fin"),
                ).first()
                merge_into(spark, preds, TABLE, out, KEYS)
                preds.unpersist()
                log(f"lot {batch_id} · {scorer.ref.model_version} · {n} trajets ({s.debut} → {s.fin}) · "
                    f"MAE {s.mae:.2f} · biais {s.bias:+.2f} min · {time.time() - t0:.1f} s")
        finally:
            batch.unpersist()

    writer = (trips.writeStream.foreachBatch(score_batch)
              .option("checkpointLocation", checkpoint)
              .queryName("score_stream"))
    writer = writer.trigger(availableNow=True) if args.available_now \
        else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
    log(f"entrée {src} ({'tous les trajets' if args.include_batch else '_source = stream'}) → {out} · "
        f"checkpoint {checkpoint} · {'available-now' if args.available_now else f'toutes les {args.trigger_seconds} s'}")
    query = writer.start()
    query.awaitTermination()  # lève l'exception de la requête si elle échoue -> code ≠ 0
    log("arrêt (plus rien à lire)" if args.available_now else "arrêt")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
