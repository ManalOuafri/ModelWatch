"""Lecture des trajets et écriture idempotente des tables Gold du bloc H (T1.7, T1.8).

Sources de trajets (`--source` des jobs) :
  - auto   : silver.trips si la table existe, sinon l'échantillon ;
  - silver : lakehouse/silver/trips ;
  - sample : lakehouse/sample/silver_trips ;
  - raw    : Parquet 2024 de data/raw passés par spark/common (to_silver + deduplicate).

Les tables produites suivent la source : depuis silver -> lakehouse/gold/<table>, depuis
l'échantillon -> lakehouse/sample/gold_<table> (on ne mélange jamais données réelles et de test).
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.common.cleaning import BATCH_PERIOD, deduplicate, to_silver
from spark.common.contracts import check_schema, get_contract, sample_path, table_path
from spark.common.salt import get_salt

RAW_FILES_2024 = [f"data/raw/yellow_tripdata_2024-{m}.parquet" for m in ("10", "11", "12")]
SOURCES = ("auto", "silver", "sample", "raw")


def log(prefix: str, msg: str) -> None:
    print(f"[{prefix}] {msg}", flush=True)


def delta_exists(path: str) -> bool:
    return os.path.isdir(os.path.join(path, "_delta_log"))


def resolve_source(source: str) -> str:
    if source not in SOURCES:
        raise ValueError(f"source inconnue : {source}")
    if source == "auto":
        return "silver" if delta_exists(table_path("silver.trips")) else "sample"
    return source


def load_trips(spark: SparkSession, source: str) -> tuple[DataFrame, str, str]:
    """Trajets au format silver.trips (schéma vérifié) -> (DataFrame, source résolue, chemin)."""
    source = resolve_source(source)
    if source == "raw":
        bronze = (
            spark.read.parquet(*RAW_FILES_2024)
            .withColumn("_source", F.lit("batch"))
            .withColumn("_ingestion_ts", F.current_timestamp())
        )
        df, _ = to_silver(bronze, get_salt(), BATCH_PERIOD)
        return check_schema(deduplicate(df), "silver.trips"), source, ",".join(RAW_FILES_2024)
    path = table_path("silver.trips") if source == "silver" else sample_path("silver.trips")
    if not delta_exists(path):
        raise FileNotFoundError(f"table Delta absente : {path}")
    return check_schema(spark.read.format("delta").load(path), "silver.trips"), source, path


def output_path(table_name: str, source: str) -> str:
    """Chemin d'une table du bloc H selon la source des trajets (réel ou échantillon)."""
    if source == "silver":
        return table_path(table_name)
    if source == "sample":
        return sample_path(table_name)
    raise ValueError(f"pas de table Gold pour la source {source!r} (utiliser silver ou sample)")


def merge_into(spark: SparkSession, df: DataFrame, table_name: str, path: str, keys: list[str]) -> None:
    """Écrit `df` dans la table Delta par MERGE sur `keys` : relancer ne double rien.

    La table est créée au premier appel avec le schéma exact du contrat (types et
    nullabilités : Delta refuse ensuite toute valeur nulle dans une colonne non nulle).
    """
    from delta.tables import DeltaTable

    contract = get_contract(table_name)
    DeltaTable.createIfNotExists(spark).location(path).addColumns(contract.schema).execute()
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(df.select(*contract.schema.fieldNames()).alias("s"), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def verify_table(spark: SparkSession, table_name: str, path: str, keys: list[str]) -> int:
    """Relit la table écrite : schéma du contrat, nulls interdits, clé unique. Renvoie le nombre de lignes."""
    df = check_schema(spark.read.format("delta").load(path), table_name, check_nulls=True)
    r = df.agg(F.count("*").alias("n"), F.countDistinct(*keys).alias("k")).first()
    if r.n != r.k:
        raise RuntimeError(f"{table_name} : {r.n - r.k} doublons sur la clé {keys} dans {path}")
    return r.n
