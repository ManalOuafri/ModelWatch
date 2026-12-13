"""Tests de la suite GE (T1.5) : elle doit rejeter les mêmes lignes que split_valid.

    python -m pytest quality -v
"""

from datetime import datetime

import pytest

from quality.great_expectations.suite import SILVER_ONLY_RULE, build_checks, prepare, run_suite
from spark.common.cleaning import BATCH_PERIOD, validation_rules
from spark.common.test_cleaning import RULE_CASES, bronze_df, bronze_row


def failed_rules(spark, *rows):
    df = prepare(bronze_df(spark, *rows), "bronze")
    success, results = run_suite(df, "bronze", BATCH_PERIOD, name="test", data_docs=False)
    return success, {r.rule for r in results if not r.success}


def test_chaque_regle_de_nettoyage_a_une_expectation(spark):  # validation_rules crée des Column Spark
    columns = ["pickup_ts", "dropoff_ts", "pickup_date", "pu_zone_id", "do_zone_id", "trip_distance_mi",
               "total_amount", "duration_min", "speed_mph", "_source", "_ingestion_ts"]
    rules = {c.rule for c in build_checks(BATCH_PERIOD, columns, "bronze")}
    assert rules == set(validation_rules(BATCH_PERIOD))


def test_silver_sans_montant_mais_avec_unicite():
    columns = ["trip_id", "pickup_ts", "dropoff_ts", "pickup_date", "pu_zone_id", "do_zone_id", "trip_distance_mi",
               "duration_min", "speed_mph", "_source", "_ingestion_ts"]
    rules = {c.rule for c in build_checks(BATCH_PERIOD, columns, "silver")}
    assert "montant_negatif" not in rules and SILVER_ONLY_RULE in rules


def test_une_ligne_valide_passe_toute_la_suite(spark):
    assert failed_rules(spark, bronze_row()) == (True, set())


def test_bornes_de_dates_en_heure_locale(spark):
    # 31/12 à 22 h à New York = 01/01 3 h UTC : dans la période batch (bug trouvé sur les données réelles).
    late = bronze_row(tpep_pickup_datetime=datetime(2024, 12, 31, 22, 0),
                      tpep_dropoff_datetime=datetime(2024, 12, 31, 22, 20))
    early = bronze_row(tpep_pickup_datetime=datetime(2024, 10, 1, 0, 5),
                       tpep_dropoff_datetime=datetime(2024, 10, 1, 0, 20))
    assert failed_rules(spark, late, early) == (True, set())


@pytest.mark.parametrize("overrides, reason", RULE_CASES)
def test_la_suite_signale_la_regle_de_la_quarantaine(spark, overrides, reason):
    # GE compte chaque règle à part : une ligne trop courte (30 s) est aussi trop rapide.
    # La raison de la quarantaine (première règle) doit toujours en faire partie.
    success, failed = failed_rules(spark, bronze_row(), bronze_row(**overrides))
    assert not success and reason in failed
