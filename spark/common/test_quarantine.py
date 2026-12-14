"""Tests de la quarantaine de Silver (T1.5)."""

from datetime import datetime

from spark.common.cleaning import BATCH_PERIOD, REJECT_REASON, to_silver
from spark.common.quarantine import QUARANTINE, distinct_stream_rejects, reject_rates, to_quarantine
from spark.common.test_cleaning import SALT, bronze_df, bronze_row


def test_quarantaine_garde_la_ligne_et_sa_raison(spark):
    bronze = bronze_df(spark, bronze_row(), bronze_row(total_amount=-22.7), bronze_row(DOLocationID=266))
    _, rejected = to_silver(bronze, SALT, BATCH_PERIOD)
    out = to_quarantine(rejected)
    assert [(f.name, f.dataType) for f in out.schema] == [(f.name, f.dataType) for f in QUARANTINE]
    rows = {r[REJECT_REASON]: r for r in out.collect()}
    assert set(rows) == {"montant_negatif", "zone_hors_1_265"}
    assert rows["montant_negatif"]["total_amount"] == -22.7 and rows["zone_hors_1_265"]["do_zone_id"] == 266
    assert rows["montant_negatif"]["_quarantine_ts"] is not None


def test_evenement_renvoye_une_seule_ligne_de_quarantaine(spark):
    # Debezium renvoie un événement : même trajet rejeté, `_ingestion_ts` différent (T2.2).
    first, later = datetime(2026, 12, 14, 9, 0, 0), datetime(2026, 12, 14, 9, 13, 31)
    bronze = bronze_df(
        spark,
        bronze_row(total_amount=-5.0, _source="stream", _ingestion_ts=later),
        bronze_row(total_amount=-5.0, _source="stream", _ingestion_ts=first),
        bronze_row(total_amount=-6.0, _source="stream", _ingestion_ts=later),  # autre rejet
        bronze_row(total_amount=-5.0, _ingestion_ts=first),  # batch : pas concerné
    )
    _, rejected = to_silver(bronze, SALT, BATCH_PERIOD)
    rows = distinct_stream_rejects(to_quarantine(rejected)).collect()
    assert sorted((r.total_amount, r._ingestion_ts) for r in rows) == [(-6.0, later), (-5.0, first)]
    assert {r._source for r in rows} == {"stream"}


def test_taux_de_rejet(spark):
    bronze = bronze_df(spark, bronze_row(), bronze_row(total_amount=-1.0), bronze_row(total_amount=-2.0),
                       bronze_row(DOLocationID=266))
    _, rejected = to_silver(bronze, SALT, BATCH_PERIOD)
    assert reject_rates(rejected, 4) == [("montant_negatif", 2, 50.0), ("zone_hors_1_265", 1, 25.0)]
