"""Tests du contrat (T0.2). Lancer depuis la racine du repo :

    python -m pytest spark/common -v
"""

import os
import sys
from datetime import date, datetime

import pyspark
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StructField, StructType, TimestampNTZType

from spark.common.contracts import (
    SILVER_TRIPS,
    TABLES,
    TIMEZONE,
    ContractError,
    check_schema,
    compare_schemas,
    sample_path,
    table_path,
)


@pytest.fixture(scope="module")
def spark():
    # Utilise le Spark embarqué par le paquet pyspark installé, même si un
    # SPARK_HOME d'une autre version existe sur la machine, et le même
    # interpréteur Python pour les workers que pour le driver.
    os.environ["SPARK_HOME"] = os.path.dirname(pyspark.__file__)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test_contracts")
        .config("spark.sql.session.timeZone", TIMEZONE)
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def silver_row(**overrides):
    """Un trajet valide au format silver.trips (dans l'ordre du contrat)."""
    row = {
        "trip_id": "a" * 64,
        "vendor_id": 2,
        "pickup_ts": datetime(2024, 10, 1, 8, 0),
        "dropoff_ts": datetime(2024, 10, 1, 8, 25),
        "pickup_date": date(2024, 10, 1),
        "pu_zone_id": 161,
        "do_zone_id": 237,
        "passenger_count": 1,
        "trip_distance_mi": 2.4,
        "duration_min": 25.0,
        "_source": "batch",
        "_ingestion_ts": datetime(2024, 12, 6, 12, 0),
    }
    row.update(overrides)
    return tuple(row[f.name] for f in SILVER_TRIPS.fields)


def all_nullable(schema: StructType) -> StructType:
    return StructType([StructField(f.name, f.dataType, True) for f in schema.fields])


# --- check_schema sur de vrais DataFrames -----------------------------------


def test_dataframe_correct_passe(spark):
    df = spark.createDataFrame([silver_row()], SILVER_TRIPS)
    assert check_schema(df, "silver.trips", check_nulls=True) is df


def test_dataframe_faux_liste_tous_les_ecarts(spark):
    # trip_id manquant, colonne brute TLC en trop, duration_min en int au lieu de double.
    df = (
        spark.createDataFrame([silver_row()], SILVER_TRIPS)
        .drop("trip_id")
        .withColumn("tpep_pickup_datetime", F.col("pickup_ts"))
        .withColumn("duration_min", F.col("duration_min").cast("int"))
    )
    with pytest.raises(ContractError) as exc:
        check_schema(df, "silver.trips")
    message = str(exc.value)
    assert "silver.trips" in message
    assert "colonnes manquantes : trip_id" in message
    assert "colonnes en trop : tpep_pickup_datetime" in message
    assert "mauvais type : duration_min (attendu double, reçu int)" in message
    assert len(exc.value.problems) == 3


def test_drapeau_nullable_ignore_mais_check_nulls_detecte(spark):
    # Schéma entièrement nullable (comme après une lecture Parquet) : accepté.
    schema = all_nullable(SILVER_TRIPS)
    ok = spark.createDataFrame([silver_row(vendor_id=None, passenger_count=None)], schema)
    check_schema(ok, "silver.trips", check_nulls=True)  # nulls autorisés : pas d'erreur

    bad = spark.createDataFrame([silver_row(), silver_row(trip_id=None)], schema)
    check_schema(bad, "silver.trips")  # sans check_nulls : seuls noms et types comptent
    with pytest.raises(ContractError, match=r"colonnes non nulles : trip_id \(1\)"):
        check_schema(bad, "silver.trips", check_nulls=True)


def test_check_nulls_sur_dataframe_vide(spark):
    df = spark.createDataFrame([], SILVER_TRIPS)
    check_schema(df, "silver.trips", check_nulls=True)


# --- compare_schemas (sans JVM) ---------------------------------------------


def test_chaque_table_est_conforme_a_elle_meme():
    for name, contract in TABLES.items():
        assert compare_schemas(contract.schema, name) == []


def test_ordre_des_colonnes_ignore():
    reordered = StructType(list(reversed(SILVER_TRIPS.fields)))
    assert compare_schemas(reordered, "silver.trips") == []


def test_timestamp_ntz_refuse():
    fields = [
        StructField(f.name, TimestampNTZType(), True) if f.name == "pickup_ts" else f
        for f in SILVER_TRIPS.fields
    ]
    assert compare_schemas(StructType(fields), "silver.trips") == [
        "mauvais type : pickup_ts (attendu timestamp, reçu timestamp_ntz)"
    ]


def test_colonnes_en_double():
    schema = StructType(SILVER_TRIPS.fields + [StructField("pu_zone_id", IntegerType())])
    assert compare_schemas(schema, "silver.trips") == ["colonnes en double : pu_zone_id"]


def test_table_inconnue():
    with pytest.raises(ValueError, match="Table inconnue"):
        compare_schemas(SILVER_TRIPS, "silver.trajets")


# --- chemins ----------------------------------------------------------------


def test_chemins_par_defaut(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_ROOT", raising=False)
    assert table_path("silver.trips") == "lakehouse/silver/trips"
    assert table_path("gold.monitoring_hourly") == "lakehouse/gold/monitoring_hourly"
    assert sample_path("silver.trips") == "lakehouse/sample/silver_trips"


def test_racine_configurable(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_ROOT", "/data/lakehouse/")
    assert table_path("gold.trips") == "/data/lakehouse/gold/trips"
