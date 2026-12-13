"""Tests de la quarantaine de Silver (T1.5)."""

from spark.common.cleaning import BATCH_PERIOD, REJECT_REASON, to_silver
from spark.common.quarantine import QUARANTINE, reject_rates, to_quarantine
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


def test_taux_de_rejet(spark):
    bronze = bronze_df(spark, bronze_row(), bronze_row(total_amount=-1.0), bronze_row(total_amount=-2.0),
                       bronze_row(DOLocationID=266))
    _, rejected = to_silver(bronze, SALT, BATCH_PERIOD)
    assert reject_rates(rejected, 4) == [("montant_negatif", 2, 50.0), ("zone_hors_1_265", 1, 25.0)]
