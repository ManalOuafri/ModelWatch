"""Échantillon Silver pour développer avant que la vraie Silver existe (T1.2).

Une semaine de trajets 2024, passée par spark/common (to_silver + deduplicate),
écrite au format exact de silver.trips dans lakehouse/sample/silver_trips (Delta,
partitionné par pickup_date). Depuis la racine du repo, socle démarré :

    docker compose -f docker/compose.core.yml exec spark-master \
        spark-submit spark/silver/build_sample.py [--start 2024-10-07] [--days 7]

Prérequis : data/raw/ rempli (scripts/download_data.sh) et TRIP_ID_SALT dans .env.
Idempotent (la table est écrasée) ; code de sortie ≠ 0 en cas d'erreur.
Limite : pas encore de Bronze, donc `_ingestion_ts` = heure de création de l'échantillon.
"""

import argparse
import sys
from datetime import date, timedelta

from pyspark.sql import functions as F

from spark.common.cleaning import BATCH_PERIOD, REJECT_REASON, deduplicate, to_silver
from spark.common.contracts import check_schema, sample_path
from spark.common.salt import get_salt
from spark.common.session import get_spark


def log(msg: str) -> None:
    print(f"[build_sample] {msg}", flush=True)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--start", type=date.fromisoformat, default=date(2024, 10, 7),
                   help="premier jour (défaut : lundi 2024-10-07)")
    p.add_argument("--days", type=int, default=7, help="nombre de jours (défaut : 7)")
    p.add_argument("--input", default=None,
                   help="Parquet TLC (défaut : data/raw/yellow_tripdata_<AAAA-MM du début>.parquet)")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    start, end = args.start, args.start + timedelta(days=args.days - 1)
    if not (BATCH_PERIOD[0] <= start and end <= BATCH_PERIOD[1]):
        raise ValueError(f"l'échantillon doit être dans la période batch {BATCH_PERIOD}")
    source = args.input or f"data/raw/yellow_tripdata_{start:%Y-%m}.parquet"
    path = sample_path("silver.trips")

    spark = get_spark("build_sample")
    log(f"source={source} semaine={start} -> {end} destination={path}")

    raw = spark.read.parquet(source)
    week = raw.filter(F.to_date("tpep_pickup_datetime").between(F.lit(start), F.lit(end)))
    bronze = week.withColumn("_source", F.lit("batch")).withColumn("_ingestion_ts", F.current_timestamp())

    silver, rejected = to_silver(bronze, get_salt(), BATCH_PERIOD)
    silver, rejected = silver.cache(), rejected.cache()
    n_in, n_silver, n_rejected = week.count(), silver.count(), rejected.count()
    log(f"lignes de la semaine={n_in} valides={n_silver} rejetées={n_rejected} ({100 * n_rejected / n_in:.2f} %)")
    for r in rejected.groupBy(REJECT_REASON).count().orderBy(F.desc("count")).collect():
        log(f"  rejet {r[REJECT_REASON]:<28} {r['count']:>8}")

    sample = check_schema(deduplicate(silver), "silver.trips", check_nulls=True)
    sample.write.format("delta").mode("overwrite").partitionBy("pickup_date").save(path)

    # Relecture : ce que H lira doit respecter le contrat.
    back = check_schema(spark.read.format("delta").load(path), "silver.trips", check_nulls=True)
    n_back, n_ids = back.count(), back.select("trip_id").distinct().count()
    days = back.agg(F.min("pickup_date"), F.max("pickup_date")).first()
    log(f"écrit et relu : {n_back} lignes, {n_silver - n_back} doublons retirés, "
        f"pickup_date {days[0]} -> {days[1]}")
    if n_back != n_ids:
        raise RuntimeError(f"{n_back - n_ids} trip_id en double dans l'échantillon")
    if days[0] < start or days[1] > end:
        raise RuntimeError("pickup_date hors de la semaine demandée")
    log("OK : check_schema('silver.trips') passe")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
