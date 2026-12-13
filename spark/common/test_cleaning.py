"""Tests du module partagé Bronze -> Silver (T1.1). Lancer depuis la racine du repo :

    python -m pytest spark/common -v
"""

import hashlib
from datetime import date, datetime

import pytest
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from spark.common.cleaning import (
    BATCH_PERIOD,
    REJECT_REASON,
    add_duration,
    add_trip_id,
    deduplicate,
    split_valid,
    standardize,
    to_silver,
)
from spark.common.contracts import TIMEZONE, check_schema
from spark.common.salt import get_salt

SALT = "s" * 64  # faux sel, propre aux tests

# Schéma Bronze tel que lu depuis les Parquet TLC (+ colonnes techniques et une colonne ignorée).
BRONZE = StructType(
    [
        StructField("VendorID", IntegerType()),
        StructField("tpep_pickup_datetime", TimestampNTZType()),
        StructField("tpep_dropoff_datetime", TimestampNTZType()),
        StructField("passenger_count", LongType()),
        StructField("trip_distance", DoubleType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("fare_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("_source", StringType()),
        StructField("_ingestion_ts", TimestampType()),
    ]
)


def bronze_row(**overrides):
    row = {
        "VendorID": 2,
        "tpep_pickup_datetime": datetime(2024, 10, 1, 8, 0, 0),
        "tpep_dropoff_datetime": datetime(2024, 10, 1, 8, 25, 0),
        "passenger_count": 1,
        "trip_distance": 2.4,
        "PULocationID": 161,
        "DOLocationID": 237,
        "fare_amount": 18.5,
        "total_amount": 22.7,
        "_source": "batch",
        "_ingestion_ts": datetime(2026, 12, 6, 12, 0, 0),
    }
    row.update(overrides)
    return tuple(row[f.name] for f in BRONZE.fields)


def bronze_df(spark, *rows):
    return spark.createDataFrame(list(rows) or [bronze_row()], BRONZE)


# --- standardize / add_duration ---------------------------------------------


def test_standardize_types_et_heure_locale_conservee(spark):
    df = standardize(bronze_df(spark))
    types = {f.name: f.dataType for f in df.schema.fields}
    assert types["pickup_ts"] == TimestampType()  # NTZ -> timestamp (§2.1)
    assert types["passenger_count"] == IntegerType()  # int64 -> int
    assert "fare_amount" not in df.columns
    # 08:00 heure locale reste 08:00 (pas de décalage de fuseau).
    assert df.selectExpr("date_format(pickup_ts, 'HH:mm')").first()[0] == "08:00"


def test_standardize_colonne_manquante(spark):
    with pytest.raises(ValueError, match="Colonnes Bronze manquantes : PULocationID"):
        standardize(bronze_df(spark).drop("PULocationID"))


def test_duree_en_minutes(spark):
    df = add_duration(standardize(bronze_df(
        spark,
        bronze_row(),
        bronze_row(tpep_dropoff_datetime=datetime(2024, 10, 1, 8, 1, 30)),
    )))
    assert [r.duration_min for r in df.collect()] == [25.0, 1.5]


# --- trip_id ------------------------------------------------------------------


def expected_trip_id(salt, vendor, pickup, dropoff, pu, do):
    """Formule du §2.1, recalculée en Python pur pour verrouiller le contrat."""
    text = "|".join([salt, vendor, pickup, dropoff, pu, do])
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def test_trip_id_suit_la_formule_du_contrat(spark):
    df = add_trip_id(standardize(bronze_df(
        spark, bronze_row(), bronze_row(VendorID=None)
    )), SALT)
    ids = [r.trip_id for r in df.collect()]
    assert ids[0] == expected_trip_id(SALT, "2", "2024-10-01 08:00:00", "2024-10-01 08:25:00", "161", "237")
    # vendor_id null -> chaîne vide, pas de trip_id null (§2.1)
    assert ids[1] == expected_trip_id(SALT, "", "2024-10-01 08:00:00", "2024-10-01 08:25:00", "161", "237")


def test_trip_id_depend_du_sel(spark):
    df = standardize(bronze_df(spark))
    assert add_trip_id(df, SALT).first().trip_id != add_trip_id(df, "t" * 64).first().trip_id


# --- règles de validation -------------------------------------------------------


#: Une ligne en défaut par règle (réutilisé par les tests de la suite GE, quality/).
RULE_CASES = [
    ({"PULocationID": None}, "colonne_obligatoire_nulle"),
    ({"_source": "autre"}, "source_inconnue"),
    ({"total_amount": -22.7}, "montant_negatif"),
    ({"DOLocationID": 266}, "zone_hors_1_265"),
    ({"tpep_pickup_datetime": datetime(2009, 1, 1, 0, 35),
      "tpep_dropoff_datetime": datetime(2009, 1, 1, 0, 50)}, "date_hors_periode"),
    ({"tpep_dropoff_datetime": datetime(2024, 10, 1, 7, 50)}, "depart_apres_arrivee"),
    ({"trip_distance": -1.0}, "distance_negative"),
    ({"tpep_dropoff_datetime": datetime(2024, 10, 1, 8, 0, 30)}, "duree_hors_1_180"),
    ({"tpep_dropoff_datetime": datetime(2024, 10, 1, 11, 1)}, "duree_hors_1_180"),
    ({"trip_distance": 40.0}, "vitesse_aberrante"),  # 40 mi en 25 min = 96 mph
    ({"tpep_dropoff_datetime": datetime(2024, 10, 1, 9, 30), "trip_distance": 1.0},
     "trajet_immobile"),  # 1 mi en 90 min = 0,67 mph
]


@pytest.mark.parametrize("overrides, reason", RULE_CASES)
def test_chaque_regle_rejette_avec_sa_raison(spark, overrides, reason):
    df = add_duration(standardize(bronze_df(spark, bronze_row(**overrides))))
    valid, rejected = split_valid(df, BATCH_PERIOD)
    assert valid.count() == 0
    assert rejected.first()[REJECT_REASON] == reason


def test_valeurs_nullables_acceptees(spark):
    df = add_duration(standardize(bronze_df(
        spark,
        bronze_row(VendorID=None, passenger_count=None),
        bronze_row(total_amount=None),  # montant absent : pas une annulation
        bronze_row(total_amount=0.0),
    )))
    valid, rejected = split_valid(df, BATCH_PERIOD)
    assert (valid.count(), rejected.count()) == (3, 0)


def test_paire_trajet_et_annulation(spark):
    # Cas réel TLC : même trajet à +22,70 $ puis -22,70 $ (litige) -> même trip_id.
    bronze = bronze_df(spark, bronze_row(), bronze_row(total_amount=-22.7))
    silver, rejected = to_silver(bronze, SALT, BATCH_PERIOD)
    assert (silver.count(), rejected.count()) == (1, 1)
    assert rejected.first()[REJECT_REASON] == "montant_negatif"
    assert "total_amount" not in silver.columns  # sert à la règle, pas au contrat


def test_bornes_incluses(spark):
    df = add_duration(standardize(bronze_df(
        spark,
        bronze_row(tpep_dropoff_datetime=datetime(2024, 10, 1, 8, 1), trip_distance=0.5),  # 1 min
        bronze_row(tpep_dropoff_datetime=datetime(2024, 10, 1, 11, 0), trip_distance=30.0),  # 180 min
        # Vitesses aux bornes : 80 mph pile, et 1 mph pile sur plus d'une heure.
        bronze_row(tpep_dropoff_datetime=datetime(2024, 10, 1, 8, 30), trip_distance=40.0),
        bronze_row(tpep_dropoff_datetime=datetime(2024, 10, 1, 10, 0), trip_distance=2.0),
        bronze_row(tpep_pickup_datetime=datetime(2024, 12, 31, 23, 50),
                   tpep_dropoff_datetime=datetime(2025, 1, 1, 0, 10)),  # dernier jour du batch
    )))
    valid, rejected = split_valid(df, BATCH_PERIOD)
    assert (valid.count(), rejected.count()) == (5, 0)


def test_distance_nulle_acceptee_sauf_trajet_immobile(spark):
    df = add_duration(standardize(bronze_df(
        spark,
        bronze_row(trip_distance=0.0),  # 25 min, 0 mi : gardé (D-05)
        bronze_row(trip_distance=0.0, tpep_dropoff_datetime=datetime(2024, 10, 1, 9, 30)),  # 90 min
    )))
    valid, rejected = split_valid(df, BATCH_PERIOD)
    assert (valid.count(), rejected.first()[REJECT_REASON]) == (1, "trajet_immobile")


# --- to_silver -------------------------------------------------------------------


def test_to_silver_respecte_le_contrat(spark):
    bronze = bronze_df(spark, bronze_row(), bronze_row(VendorID=None), bronze_row(trip_distance=-1.0))
    silver, rejected = to_silver(bronze, SALT, BATCH_PERIOD)
    check_schema(silver, "silver.trips", check_nulls=True)
    assert (silver.count(), rejected.count()) == (2, 1)
    row = silver.filter("vendor_id = 2").first()
    assert row.pickup_date == date(2024, 10, 1)
    assert row.duration_min == 25.0
    assert row._source == "batch"


def test_to_silver_refuse_un_mauvais_fuseau(spark):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        with pytest.raises(RuntimeError, match="America/New_York"):
            to_silver(bronze_df(spark), SALT, BATCH_PERIOD)
    finally:
        spark.conf.set("spark.sql.session.timeZone", TIMEZONE)


# --- deduplicate -----------------------------------------------------------------


def test_deduplicate_garde_une_ligne_par_trip_id_toujours_la_meme(spark):
    first = datetime(2026, 12, 6, 12, 0, 0)
    bronze = bronze_df(
        spark,
        bronze_row(_ingestion_ts=datetime(2026, 12, 6, 13, 0, 0), passenger_count=3),
        bronze_row(_ingestion_ts=first, passenger_count=2),  # même trajet, arrivé plus tôt
        bronze_row(PULocationID=100),  # autre trajet
    )
    silver, _ = to_silver(bronze, SALT, BATCH_PERIOD)
    for _ in range(2):  # même résultat à chaque calcul
        rows = deduplicate(silver).collect()
        assert len(rows) == 2
        kept = [r for r in rows if r.pu_zone_id == 161][0]
        assert (kept._ingestion_ts, kept.passenger_count) == (first, 2)
    check_schema(deduplicate(silver), "silver.trips", check_nulls=True)


# --- sel -------------------------------------------------------------------------


def test_sel(monkeypatch):
    monkeypatch.delenv("TRIP_ID_SALT", raising=False)
    with pytest.raises(RuntimeError, match="absent ou vide"):
        get_salt()
    monkeypatch.setenv("TRIP_ID_SALT", "court")
    with pytest.raises(RuntimeError, match="trop court"):
        get_salt()
    monkeypatch.setenv("TRIP_ID_SALT", SALT)
    assert get_salt() == SALT
