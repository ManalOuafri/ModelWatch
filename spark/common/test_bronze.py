"""Tests de la table Bronze commune (T1.4). Lancer depuis la racine du repo :

    python -m pytest spark/common -v
"""

import json
from datetime import datetime

import pytest
from pyspark.sql.types import LongType, StructField, StructType, StringType

from spark.common.bronze import BRONZE_TRIPS, conform, from_debezium
from spark.common.cleaning import STREAM_PERIOD, to_silver

SALT = "s" * 64

# 31/12/2024 20:54:50.123456, heure locale NY, encodée par Debezium « comme si UTC ».
PICKUP_US = 1735678490123456
DROPOFF_US = PICKUP_US + 20 * 60 * 1_000_000

ROW = {
    "replay_id": 20250100007624,
    "vendorid": 2,
    "tpep_pickup_datetime": PICKUP_US,
    "tpep_dropoff_datetime": DROPOFF_US,
    "passenger_count": 1,
    "trip_distance": 1.39,
    "ratecodeid": 1,
    "store_and_fwd_flag": "N",
    "pulocationid": 246,
    "dolocationid": 48,
    "payment_type": 1,
    "fare_amount": 28.2,
    "extra": 1.0,
    "mta_tax": 0.5,
    "tip_amount": 6.64,
    "tolls_amount": 0.0,
    "improvement_surcharge": 1.0,
    "total_amount": 39.84,
    "congestion_surcharge": 2.5,
    "airport_fee": 0.0,
    "cbd_congestion_fee": 0.75,
}

KAFKA = StructType([StructField("value", StringType()), StructField("offset", LongType())])


def kafka_df(spark, events):
    rows = [(json.dumps(e), offset) for offset, e in enumerate(events)]
    return spark.createDataFrame(rows, KAFKA)


def test_from_debezium_schema_et_valeurs(spark):
    out = from_debezium(kafka_df(spark, [{"before": None, "after": ROW, "op": "c"}]))
    assert [(f.name, f.dataType) for f in out.schema] == [(f.name, f.dataType) for f in BRONZE_TRIPS]
    row = out.collect()[0]
    # Même heure locale que dans la source : aucun décalage de fuseau.
    assert row["tpep_pickup_datetime"] == datetime(2024, 12, 31, 20, 54, 50, 123456)
    assert row["tpep_dropoff_datetime"] == datetime(2024, 12, 31, 21, 14, 50, 123456)
    assert row["VendorID"] == 2 and row["PULocationID"] == 246 and row["Airport_fee"] == 0.0
    assert row["cbd_congestion_fee"] == 0.75
    assert (row["_source"], row["_op"], row["_replay_id"], row["_kafka_offset"]) == (
        "stream", "c", 20250100007624, 0,
    )
    assert row["_source_file"] is None and row["_ingestion_ts"] is not None


def test_from_debezium_garde_les_suppressions_et_les_messages_illisibles(spark):
    events = [{"before": ROW, "after": None, "op": "d"}]
    out = from_debezium(kafka_df(spark, events).union(spark.createDataFrame([("pas du json", 9)], KAFKA)))
    rows = {r["_kafka_offset"]: r for r in out.collect()}
    assert rows[0]["_op"] == "d" and rows[0]["_replay_id"] == ROW["replay_id"]  # valeurs de before
    assert rows[9]["_op"] is None and rows[9]["VendorID"] is None  # gardé, rejeté en Silver


def test_bronze_stream_passe_dans_to_silver(spark):
    bronze = from_debezium(
        kafka_df(spark, [{"before": None, "after": {**ROW, "tpep_pickup_datetime": 1736078400000000,
                                                     "tpep_dropoff_datetime": 1736079600000000},
                          "op": "c"}])
    )
    silver, rejected = to_silver(bronze, SALT, STREAM_PERIOD)
    # pickup_ts est un timestamp : relu en heure locale NY par date_format (fuseau de la session).
    row = silver.selectExpr("date_format(pickup_ts, 'yyyy-MM-dd HH:mm') AS pickup", "duration_min").first()
    assert (row["pickup"], row["duration_min"]) == ("2025-01-05 12:00", 20.0)
    assert rejected.count() == 0


def test_conform_ajoute_les_colonnes_absentes_et_refuse_les_inconnues(spark):
    df = spark.createDataFrame([(1, "batch")], "VendorID int, _source string")
    out = conform(df)
    assert out.columns == BRONZE_TRIPS.fieldNames()
    assert out.collect()[0]["cbd_congestion_fee"] is None
    with pytest.raises(ValueError, match="nouvelle_colonne"):
        conform(df.withColumn("nouvelle_colonne", df["VendorID"]))
