"""Quarantaine de Silver (T1.5) : lignes rejetées par `split_valid`, avec la règle en cause.

Table `lakehouse/silver/quarantine` (Delta), interne au bloc M comme Bronze (hors contrat).
Une ligne = une ligne Bronze rejetée, aux noms du contrat (après `standardize`), avec
`total_amount`, `duration_min`, `_reject_reason` (première règle non respectée, ordre de
`validation_rules`) et `_quarantine_ts`. Partitionnée par `_source`, comme Bronze :
le batch remplace sa partition, le streaming ajoute dans la sienne sans doublon (T1.6, T2.1).
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from spark.common.cleaning import RAW_COLUMNS, REJECT_REASON, RULE_COLUMNS
from spark.common.contracts import lakehouse_root

QUARANTINE = StructType(
    [
        *[StructField(name, dtype) for name, dtype in RAW_COLUMNS.values()],
        *[StructField(name, dtype) for name, dtype in RULE_COLUMNS.items()],
        StructField("duration_min", DoubleType()),
        StructField("_source", StringType()),
        StructField("_ingestion_ts", TimestampType()),
        StructField(REJECT_REASON, StringType()),
        StructField("_quarantine_ts", TimestampType()),
    ]
)
PARTITION_COLUMN = "_source"

#: Colonnes qui identifient une ligne de quarantaine en streaming : tout sauf les horodatages
#: techniques. `_ingestion_ts` change si Debezium renvoie un événement dans un autre micro-lot
#: (livraison « au moins une fois », T2.2) : il ne doit pas en faire une nouvelle ligne.
STREAM_KEY = [f.name for f in QUARANTINE.fields if f.name not in ("_ingestion_ts", "_quarantine_ts")]


def quarantine_path() -> str:
    return f"{lakehouse_root()}/silver/quarantine"


def to_quarantine(rejected: DataFrame) -> DataFrame:
    """Lignes rejetées de `to_silver` / `split_valid` -> lignes de quarantaine (schéma QUARANTINE)."""
    return rejected.withColumn("_quarantine_ts", F.current_timestamp()).select(
        *[F.col(f.name).cast(f.dataType).alias(f.name) for f in QUARANTINE.fields]
    )


def write_quarantine_batch(rejected: DataFrame, source: str = "batch") -> None:
    """Remplace la partition `source` de la quarantaine (idempotent : relancer ne double rien)."""
    (
        to_quarantine(rejected)
        .filter(F.col(PARTITION_COLUMN) == source)
        .repartition(1)  # quelques centaines de milliers de lignes : un seul fichier suffit
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{PARTITION_COLUMN} = '{source}'")
        .partitionBy(PARTITION_COLUMN)
        .save(quarantine_path())
    )


def distinct_stream_rejects(quarantine_rows: DataFrame) -> DataFrame:
    """Lignes `stream` d'un micro-lot, une seule par `STREAM_KEY` (la plus ancienne `_ingestion_ts`)."""
    first = F.min("_ingestion_ts").over(Window.partitionBy(*STREAM_KEY))
    return (
        quarantine_rows.filter(F.col(PARTITION_COLUMN) == "stream")
        .withColumn("_first_ts", first)
        .filter(F.col("_ingestion_ts").eqNullSafe(F.col("_first_ts")))
        .drop("_first_ts")
        .dropDuplicates(STREAM_KEY)
    )


def merge_quarantine_stream(rejected: DataFrame) -> int:
    """Streaming : ajoute à la partition `stream` les lignes rejetées qui n'y sont pas déjà.

    Comparaison sur `STREAM_KEY` : un micro-lot refait, un rejeu complet des événements
    (nouveau checkpoint) ou un événement renvoyé par Debezium n'ajoute aucun doublon ;
    la première copie arrivée est gardée. Retourne le nombre de lignes du lot après
    dédoublonnage dans le lot (avant comparaison avec la table).
    """
    spark = rejected.sparkSession
    rows = distinct_stream_rejects(to_quarantine(rejected)).persist()
    try:
        n = rows.count()
        if n == 0:
            return 0
        path = quarantine_path()
        if not DeltaTable.isDeltaTable(spark, path):
            rows.coalesce(1).write.format("delta").partitionBy(PARTITION_COLUMN).save(path)
            return n
        same = " AND ".join(f"t.{c} <=> s.{c}" for c in STREAM_KEY)
        (
            DeltaTable.forPath(spark, path).alias("t")
            .merge(rows.coalesce(1).alias("s"), f"t.{PARTITION_COLUMN} = 'stream' AND {same}")
            .whenNotMatchedInsertAll()
            .execute()
        )
        return n
    finally:
        rows.unpersist()


def reject_rates(rejected: DataFrame, total: int) -> list[tuple[str, int, float]]:
    """(règle, lignes, % du total) par motif de rejet, du plus fréquent au moins fréquent."""
    rows = rejected.groupBy(REJECT_REASON).count().orderBy(F.desc("count")).collect()
    return [(r[REJECT_REASON], r["count"], 100.0 * r["count"] / total if total else 0.0) for r in rows]
