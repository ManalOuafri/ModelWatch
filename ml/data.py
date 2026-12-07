"""Lecture des trajets et écriture idempotente des tables Gold du bloc H (T1.7, T1.8).

Sources de trajets (`--source` des jobs) :
  - auto   : silver.trips si la table existe, sinon l'échantillon ;
  - silver : lakehouse/silver/trips ;
  - sample : lakehouse/sample/silver_trips ;
  - raw    : Parquet 2024 de data/raw passés par spark/common (to_silver + deduplicate) ;
  - raw_all: Parquet 2024 + 2025 (même traitement, période STREAM_PERIOD pour 2025) : sert à
             construire hors ligne un historique de monitoring qui couvre la dérive de 2025 (T2.6).

Les tables produites suivent la source : depuis silver -> lakehouse/gold/<table>, depuis
l'échantillon -> lakehouse/sample/gold_<table>, depuis les Parquet bruts -> lakehouse/dev/gold_<table>
(on ne mélange jamais données réelles, échantillon et historique de développement).
"""

from __future__ import annotations

import os
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.common.cleaning import BATCH_PERIOD, STREAM_PERIOD, deduplicate, to_silver
from spark.common.contracts import check_schema, get_contract, lakehouse_root, sample_path, table_path
from spark.common.salt import get_salt

RAW_FILES_2024 = [f"data/raw/yellow_tripdata_2024-{m}.parquet" for m in ("10", "11", "12")]
RAW_FILES_2025 = [f"data/raw/yellow_tripdata_2025-{m}.parquet" for m in ("01", "02")]
SOURCES = ("auto", "silver", "sample", "raw", "raw_all")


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


def _between(df: DataFrame, start: str | None, end: str | None) -> DataFrame:
    if start:
        df = df.filter(F.col("pickup_date") >= F.lit(start))
    if end:
        df = df.filter(F.col("pickup_date") <= F.lit(end))
    return df


def _raw_silver(spark: SparkSession, files: list[str], period, source_tag: str) -> DataFrame:
    bronze = (
        spark.read.parquet(*files)
        .withColumn("_source", F.lit(source_tag))
        .withColumn("_ingestion_ts", F.current_timestamp())
    )
    return to_silver(bronze, get_salt(), period)[0]


def load_trips(spark: SparkSession, source: str, start: str | None = None,
               end: str | None = None) -> tuple[DataFrame, str, str]:
    """Trajets au format silver.trips (schéma vérifié) -> (DataFrame, source résolue, chemin).

    `start` / `end` (AAAA-MM-JJ, inclus) filtrent sur pickup_date ; pour les Parquet bruts, le
    filtre passe avant la déduplication (même trip_id => même départ, donc résultat identique).
    """
    source = resolve_source(source)
    if source in ("raw", "raw_all"):
        # Fichiers lus séparément : les Parquet 2025 ont une colonne en plus (cbd_congestion_fee).
        df = _raw_silver(spark, RAW_FILES_2024, BATCH_PERIOD, "batch")
        files = list(RAW_FILES_2024)
        if source == "raw_all":
            df = df.unionByName(_raw_silver(spark, RAW_FILES_2025, STREAM_PERIOD, "stream"))
            files += RAW_FILES_2025
        df = deduplicate(_between(df, start, end))
        return check_schema(df, "silver.trips"), source, ",".join(files)
    path = table_path("silver.trips") if source == "silver" else sample_path("silver.trips")
    if not delta_exists(path):
        raise FileNotFoundError(f"table Delta absente : {path}")
    df = _between(spark.read.format("delta").load(path), start, end)
    return check_schema(df, "silver.trips"), source, path


def output_path(table_name: str, source: str) -> str:
    """Chemin d'une table du bloc H selon la source des trajets (réel ou échantillon)."""
    if source == "silver":
        return table_path(table_name)
    if source == "sample":
        return sample_path(table_name)
    if source in ("raw", "raw_all"):
        c = get_contract(table_name)
        return f"{lakehouse_root()}/dev/{c.layer}_{c.table}"
    raise ValueError(f"source inconnue : {source!r}")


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


def split_days(days: list[date], train_end: str | None = None,
               val_end: str | None = None) -> tuple[date, date, date, date]:
    """Découpage temporel par jours entiers -> (début, fin du train, fin de la validation, fin du test).

    Par défaut : 70 % des jours pour le train, 15 % pour la validation, 15 % pour le test
    (au moins un jour chacun). Ex. échantillon de 7 jours : 5 / 1 / 1 ; oct.–déc. : 64 / 14 / 14.
    """
    days = sorted(days)
    if len(days) < 3:
        raise ValueError(f"au moins 3 jours de données nécessaires, {len(days)} trouvés")
    n_eval = max(1, round(0.15 * len(days)))
    t_end = date.fromisoformat(train_end) if train_end else days[len(days) - 2 * n_eval - 1]
    v_end = date.fromisoformat(val_end) if val_end else days[len(days) - n_eval - 1]
    if not days[0] <= t_end < v_end < days[-1]:
        raise ValueError(f"découpage invalide : train ≤ {t_end}, validation ≤ {v_end}, données {days[0]} → {days[-1]}")
    return days[0], t_end, v_end, days[-1]
