"""Quarantaine de Silver (T1.5) : lignes rejetées par `split_valid`, avec la règle en cause.

Table `lakehouse/silver/quarantine` (Delta), interne au bloc M comme Bronze (hors contrat).
Une ligne = une ligne Bronze rejetée, aux noms du contrat (après `standardize`), avec
`total_amount`, `duration_min`, `_reject_reason` (première règle non respectée, ordre de
`validation_rules`) et `_quarantine_ts`. Partitionnée par `_source`, comme Bronze :
le batch remplace sa partition, le streaming ajoute dans la sienne (T1.6).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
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


def reject_rates(rejected: DataFrame, total: int) -> list[tuple[str, int, float]]:
    """(règle, lignes, % du total) par motif de rejet, du plus fréquent au moins fréquent."""
    rows = rejected.groupBy(REJECT_REASON).count().orderBy(F.desc("count")).collect()
    return [(r[REJECT_REASON], r["count"], 100.0 * r["count"] / total if total else 0.0) for r in rows]
