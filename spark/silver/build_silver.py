"""Silver : bronze.trips -> silver.trips + quarantaine, pour les deux chemins (T1.6).

    docker compose -f docker/compose.core.yml exec spark-master \
        spark-submit spark/silver/build_silver.py --mode batch
    docker compose -f docker/compose.core.yml --profile streaming up -d silver-stream   # mode stream

Les deux modes appellent `to_silver` (spark/common/cleaning.py) : mêmes règles, même trip_id.

--mode batch  : Bronze `_source = batch` -> déduplication (`deduplicate`) -> suite GE `silver`
                **avant** écriture (bloquante : rien n'est écrit si une ligne échoue) ->
                silver.trips (replaceWhere sur les dates 2024) + quarantaine (partition batch).
--mode stream : Bronze `_source = stream` lu comme un flux Delta -> micro-lots (foreachBatch) :
                MERGE « insérer si le trip_id est absent » dans silver.trips (aucun doublon,
                même si un micro-lot est refait) + quarantaine (ajout idempotent, txnVersion).
                GE n'est pas lancé à chaque micro-lot : `quality/run_checks.py --layer silver
                --source stream` contrôle la partie stream à la demande (Airflow).

Batch et stream écrivent des dates différentes (2024 / 2025, règle date_hors_periode) : ils
peuvent tourner en même temps sans conflit Delta. Idempotent ; code de sortie ≠ 0 en cas d'erreur.
"""

import argparse
import sys
import time

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from quality.great_expectations.suite import data_docs_index, prepare, run_suite
from spark.common.bronze import bronze_path, checkpoint_path
from spark.common.cleaning import BATCH_PERIOD, STREAM_PERIOD, deduplicate, to_silver
from spark.common.contracts import check_schema, get_contract, table_path
from spark.common.quarantine import (
    PARTITION_COLUMN as QUARANTINE_PARTITION,
    quarantine_path,
    reject_rates,
    to_quarantine,
    write_quarantine_batch,
)
from spark.common.salt import get_salt
from spark.common.session import get_spark

TABLE = "silver.trips"
PARTITIONS = list(get_contract(TABLE).partition_by)  # ["pickup_date"]
CHECKPOINT = "silver_stream"
#: Événements Debezium qui sont des trajets : insertion (c) et lecture du snapshot initial (r).
#: Un message illisible (_op nul) passe aussi : to_silver l'envoie en quarantaine.
TRIP_EVENTS = ("c", "r")


def log(msg: str) -> None:
    print(f"[build_silver] {msg}", flush=True)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--mode", choices=["batch", "stream"], required=True)
    p.add_argument("--trigger-seconds", type=int, default=30, help="stream : intervalle entre micro-lots")
    p.add_argument("--max-files", type=int, default=20, help="stream : fichiers Bronze max par micro-lot")
    p.add_argument("--available-now", action="store_true",
                   help="stream : traite ce qui est déjà dans Bronze puis s'arrête (tests)")
    return p.parse_args()


def period_filter(period) -> str:
    return f"pickup_date >= '{period[0]}' AND pickup_date <= '{period[1]}'"


# ---------------------------------------------------------------------------
# Batch
# ---------------------------------------------------------------------------


def run_batch(spark: SparkSession, salt: str) -> None:
    path = table_path(TABLE)
    bronze = spark.read.format("delta").load(bronze_path()).filter(F.col("_source") == "batch")
    silver, rejected = to_silver(bronze, salt, BATCH_PERIOD)
    silver, rejected = deduplicate(silver).persist(), rejected.persist()

    n_bronze, n_silver, n_rejected = bronze.count(), silver.count(), rejected.count()
    log(f"Bronze batch={n_bronze} · Silver={n_silver} · quarantaine={n_rejected} "
        f"({100 * n_rejected / n_bronze:.2f} %) · doublons retirés={n_bronze - n_rejected - n_silver}")

    # Contrôle GE bloquant avant publication : rien n'est écrit si une ligne échoue.
    success, results = run_suite(prepare(silver, "silver"), "silver", BATCH_PERIOD, name="silver_batch")
    for r in results:
        if not r.success:
            log(f"  GE KO {r.rule:<26} {r.unexpected} lignes · {r.description}")
    if not success:
        raise RuntimeError(f"la suite GE échoue : {TABLE} n'est pas écrite (Data Docs : {data_docs_index()})")
    log(f"GE : {len(results)} expectations OK · Data Docs : {data_docs_index()}")

    (
        check_schema(silver, TABLE)
        .repartition(*PARTITIONS)  # un fichier par jour (sinon ~200 fichiers par jour : 18 000 au total)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", period_filter(BATCH_PERIOD))  # les dates du stream (2025) restent
        .partitionBy(*PARTITIONS)
        .save(path)
    )
    write_quarantine_batch(rejected, "batch")
    for rule, n, pct in reject_rates(rejected, n_bronze):
        log(f"  quarantaine {rule:<26} {n:>9} ({pct:6.3f} %)")

    # Relecture : contrat (nulls compris), pas de doublon, bon nombre de lignes.
    back = check_schema(spark.read.format("delta").load(path), TABLE, check_nulls=True)
    batch_back = back.filter(period_filter(BATCH_PERIOD))
    n_back, n_ids = batch_back.count(), back.select("trip_id").distinct().count()
    if n_back != n_silver:
        raise RuntimeError(f"{TABLE} relue : {n_back} lignes 2024 au lieu de {n_silver}")
    if n_ids != back.count():
        raise RuntimeError(f"{TABLE} contient des trip_id en double")
    log(f"OK : {TABLE} relue, {n_back} lignes batch, trip_id unique, check_schema passe")


# ---------------------------------------------------------------------------
# Stream
# ---------------------------------------------------------------------------


def merge_new_trips(spark: SparkSession, silver: DataFrame, path: str) -> None:
    """Insère les trajets dont le trip_id n'est pas encore dans silver.trips (idempotent).

    La condition liste les dates du micro-lot : Delta ne lit que ces partitions, et sait
    qu'il n'y a pas de conflit avec le batch qui réécrit les dates 2024.
    """
    dates = [r[0] for r in silver.select("pickup_date").distinct().collect()]
    if not dates:
        return
    if not DeltaTable.isDeltaTable(spark, path):  # stream lancé avant le premier batch
        silver.write.format("delta").mode("append").partitionBy(*PARTITIONS).save(path)
        return
    in_dates = ", ".join(f"DATE'{d}'" for d in dates)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(silver.alias("s"),
               f"t.pickup_date IN ({in_dates}) AND t.pickup_date = s.pickup_date AND t.trip_id = s.trip_id")
        .whenNotMatchedInsertAll()
        .execute()
    )


def run_stream(spark: SparkSession, salt: str, args: argparse.Namespace) -> None:
    path, checkpoint = table_path(TABLE), checkpoint_path(CHECKPOINT)
    bronze = (
        spark.readStream.format("delta")
        # Le batch Bronze remplace sa partition (replaceWhere) : ces commits ne concernent pas
        # le stream, on les saute au lieu de s'arrêter sur « data update ».
        .option("skipChangeCommits", "true")
        .option("maxFilesPerTrigger", args.max_files)
        .load(bronze_path())
        .filter(F.col("_source") == "stream")
        .filter(F.col("_op").isNull() | F.col("_op").isin(*TRIP_EVENTS))
    )

    def process(batch: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        silver, rejected = to_silver(batch, salt, STREAM_PERIOD)
        silver, rejected = deduplicate(silver).persist(), rejected.persist()
        try:
            n_silver, n_rejected = silver.count(), rejected.count()
            if n_silver + n_rejected == 0:
                return
            merge_new_trips(spark, silver, path)
            (
                to_quarantine(rejected).coalesce(1).write.format("delta").mode("append")
                # Micro-lot refait après une panne : Delta ignore la 2e écriture du même lot.
                .option("txnAppId", "silver_stream_quarantine").option("txnVersion", batch_id)
                .partitionBy(QUARANTINE_PARTITION)
                .save(quarantine_path())
            )
            log(f"lot {batch_id} · {n_silver} trajets → Silver (MERGE) · {n_rejected} en quarantaine · "
                f"{time.time() - t0:.1f} s")
        finally:
            silver.unpersist()
            rejected.unpersist()

    writer = (
        bronze.writeStream.foreachBatch(process)
        .option("checkpointLocation", checkpoint)
        .queryName(CHECKPOINT)
    )
    writer = writer.trigger(availableNow=True) if args.available_now \
        else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
    log(f"stream : {bronze_path()} (_source = stream) → {path} · checkpoint {checkpoint}")
    query = writer.start()
    # Arrêt (docker stop) : la JVM coupe la requête ; le micro-lot en cours est refait au
    # redémarrage (checkpoint), sans doublon (MERGE + txnVersion).
    query.awaitTermination()
    if query.exception():
        raise RuntimeError(f"requête streaming en échec : {query.exception()}")


def main() -> int:
    args = parse_args()
    spark = get_spark(f"silver_{args.mode}")
    salt = get_salt()
    if args.mode == "batch":
        run_batch(spark, salt)
    else:
        run_stream(spark, salt, args)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
