"""Exploration des Parquet 2024 et choix des features du modèle 1 (T0.6, D-05).

Lit les Parquet bruts oct.–déc. 2024, applique les règles de `spark/common` (les mêmes
que Silver) et mesure :
  1. volumes et rejets par règle ;
  2. la règle `montant_negatif` : les montants négatifs sont-ils des annulations
     d'un trajet présent à +x $ ? ;
  3. sur les lignes valides : distribution des durées, cas suspects (vitesse,
     zones inconnues, passagers) ;
  4. le pouvoir prédictif des features connues au départ (MAE d'une médiane par
     groupe, apprise sur oct.–nov., mesurée sur déc.).

Lancement (venv, sans Delta) :
    .venv/bin/python -m ml.training.explore_2024 [--fraction 1.0]
Écrit seulement sur la sortie standard ; ne modifie aucune table.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.common.cleaning import (
    BATCH_PERIOD,
    REJECT_REASON,
    add_duration,
    split_valid,
    standardize,
)
from spark.common.session import get_spark

RAW_FILES = [f"data/raw/yellow_tripdata_2024-{m}.parquet" for m in ("10", "11", "12")]
TRAIN_END = date(2024, 11, 30)  # oct.–nov. = apprentissage, déc. = évaluation (aperçu)


def title(text: str) -> None:
    print(f"\n=== {text} ===", flush=True)


def show(df: DataFrame, n: int = 30) -> None:
    df.show(n, truncate=False)


def load_raw(spark: SparkSession, fraction: float) -> DataFrame:
    raw = spark.read.parquet(*RAW_FILES)
    if fraction < 1.0:
        raw = raw.sample(fraction=fraction, seed=42)
    return raw.withColumn("_source", F.lit("batch")).withColumn("_ingestion_ts", F.current_timestamp())


def rejects_report(flagged: DataFrame, total: int) -> None:
    title("Rejets par règle de spark/common (première règle violée)")
    show(
        flagged.groupBy(F.coalesce(F.col(REJECT_REASON), F.lit("(valide)")).alias("regle"))
        .count()
        .withColumn("pct", F.round(F.col("count") * 100 / total, 3))
        .orderBy(F.desc("count"))
    )


def negative_amounts_report(raw: DataFrame) -> None:
    """Vérifie que chaque montant négatif a un jumeau positif (même clé, montant opposé)."""
    title("Montants négatifs : annulations d'un trajet existant ?")
    key = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID"]
    neg = raw.filter(F.col("total_amount") < 0)
    pos = raw.filter(F.col("total_amount") > 0).select(*key, F.col("total_amount").alias("pos_amount"))
    n_neg = neg.count()
    print(f"lignes à montant négatif : {n_neg}")
    show(neg.groupBy("payment_type").count().orderBy(F.desc("count")), 10)
    matched = neg.join(pos, key, "left").withColumn(
        "jumeau",
        F.when(F.col("pos_amount").isNull(), "aucun trajet de même clé")
        .when(F.abs(F.col("pos_amount") + F.col("total_amount")) < 0.01, "jumeau exact à +x $")
        .otherwise("même clé, montant différent"),
    )
    # Une ligne négative peut avoir plusieurs lignes positives de même clé : on garde le meilleur cas.
    rank = F.when(F.col("jumeau").startswith("jumeau"), 0).when(F.col("jumeau").startswith("même"), 1).otherwise(2)
    best = matched.withColumn("_r", rank).groupBy(*key, "total_amount").agg(F.min("_r").alias("_r"))
    show(
        best.groupBy("_r").count()
        .withColumn("cas", F.expr("CASE _r WHEN 0 THEN 'jumeau exact à +x $' WHEN 1 THEN 'même clé, montant différent' ELSE 'aucun trajet de même clé' END"))
        .withColumn("pct", F.round(F.col("count") * 100 / F.lit(max(n_neg, 1)), 2))
        .select("cas", "count", "pct").orderBy("_r"),
        5,
    )
    title("Durée des lignes négatives (minutes) : quantiles 1/25/50/75/99 %")
    dur = (F.col("tpep_dropoff_datetime").cast("timestamp").cast("double")
           - F.col("tpep_pickup_datetime").cast("timestamp").cast("double")) / 60
    print("toutes :", neg.select(dur.alias("d")).approxQuantile("d", [0.01, 0.25, 0.5, 0.75, 0.99], 0.001))
    # Sans jumeau : trajets réellement effectués puis remboursés, ou écritures isolées ?
    orphans = neg.join(pos.select(*key).distinct(), key, "left_anti")
    print("sans jumeau :", orphans.select(dur.alias("d")).approxQuantile("d", [0.01, 0.25, 0.5, 0.75, 0.99], 0.001))
    show(orphans.groupBy("payment_type").count().orderBy(F.desc("count")), 10)
    show(orphans.select(
        F.sum((F.col("trip_distance") == 0).cast("int")).alias("distance_0"),
        F.sum((F.col("PULocationID") == F.col("DOLocationID")).cast("int")).alias("meme_zone"),
        F.percentile_approx("trip_distance", 0.5).alias("distance_mediane"),
        F.percentile_approx("total_amount", 0.5).alias("montant_median"),
    ), 1)


def valid_report(valid: DataFrame, raw_extra: DataFrame) -> None:
    n = valid.count()
    title(f"Lignes valides : {n}")

    print("durée (min), quantiles 0,1/1/5/25/50/75/95/99/99,9 % :")
    print([round(x, 2) for x in valid.approxQuantile("duration_min", [0.001, 0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99, 0.999], 0.0005)])
    show(valid.select(F.mean("duration_min").alias("moyenne"), F.stddev("duration_min").alias("ecart_type")), 1)

    title("Histogramme des durées (tranches de 5 min, tronqué à 120)")
    show(
        valid.withColumn("tranche", F.least(F.floor(F.col("duration_min") / 5) * 5, F.lit(120)))
        .groupBy("tranche").count().withColumn("pct", F.round(F.col("count") * 100 / n, 2)).orderBy("tranche"),
        30,
    )

    title("Cas suspects parmi les lignes valides")
    speed = F.col("trip_distance_mi") / (F.col("duration_min") / 60)
    checks = {
        "distance = 0": F.col("trip_distance_mi") == 0,
        "distance > 100 mi": F.col("trip_distance_mi") > 100,
        "vitesse > 80 mph": speed > 80,
        "vitesse < 1 mph et durée > 60 min": (speed < 1) & (F.col("duration_min") > 60),
        "passenger_count null": F.col("passenger_count").isNull(),
        "passenger_count = 0": F.col("passenger_count") == 0,
        "passenger_count > 6": F.col("passenger_count") > 6,
        "départ zone 264/265 (inconnue)": F.col("pu_zone_id").isin(264, 265),
        "arrivée zone 264/265 (inconnue)": F.col("do_zone_id").isin(264, 265),
        "même zone départ/arrivée": F.col("pu_zone_id") == F.col("do_zone_id"),
        "vendor_id null": F.col("vendor_id").isNull(),
    }
    row = valid.select(*[F.sum(c.cast("int")).alias(k) for k, c in checks.items()]).first().asDict()
    for k, v in row.items():
        print(f"  {k:<40} {v:>10}  {v * 100 / n:6.2f} %")

    title("Colonnes brutes hors contrat (lignes valides) : RatecodeID, store_and_fwd_flag, vendeurs")
    show(raw_extra.groupBy("RatecodeID").count().orderBy(F.desc("count")), 10)
    show(raw_extra.groupBy("store_and_fwd_flag").count(), 5)
    show(valid.groupBy("vendor_id").count().orderBy("vendor_id"), 10)
    show(valid.groupBy("passenger_count").count().orderBy("passenger_count"), 15)

    title("Durée médiane par heure de départ et par jour de la semaine")
    show(valid.groupBy(F.hour("pickup_ts").alias("heure")).agg(
        F.count("*").alias("n"), F.percentile_approx("duration_min", 0.5).alias("mediane")).orderBy("heure"), 24)
    show(valid.groupBy(F.dayofweek("pickup_ts").alias("jour_1_dim")).agg(
        F.count("*").alias("n"), F.percentile_approx("duration_min", 0.5).alias("mediane")).orderBy("jour_1_dim"), 7)

    title("Volume par jour (jours fériés, coupures de données)")
    show(valid.groupBy("pickup_date").count().orderBy("count"), 10)


def predictive_power_report(valid: DataFrame) -> None:
    """MAE de la médiane par groupe (apprise sur oct.–nov., mesurée sur déc.) : plus c'est bas,
    plus le groupe explique la durée. Toutes les clés sont connues au départ du trajet."""
    df = (
        valid.withColumn("hour", F.hour("pickup_ts"))
        .withColumn("dow", F.dayofweek("pickup_ts"))
        .withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
        .withColumn("train", F.col("pickup_date") <= F.lit(TRAIN_END))
    )
    train, test = df.filter("train"), df.filter("NOT train")
    global_median = train.approxQuantile("duration_min", [0.5], 0.001)[0]
    groupings = {
        "constante (médiane globale)": [],
        "heure": ["hour"],
        "zone de départ": ["pu_zone_id"],
        "paire de zones (baseline)": ["pu_zone_id", "do_zone_id"],
        "paire de zones × week-end": ["pu_zone_id", "do_zone_id", "is_weekend"],
        "paire de zones × heure": ["pu_zone_id", "do_zone_id", "hour"],
    }
    title("Pouvoir prédictif : MAE (min) sur déc. d'une médiane par groupe apprise sur oct.–nov.")
    for label, keys in groupings.items():
        if keys:
            med = train.groupBy(*keys).agg(F.percentile_approx("duration_min", 0.5).alias("pred"))
            scored = test.join(med, keys, "left").withColumn("pred", F.coalesce("pred", F.lit(global_median)))
        else:
            scored = test.withColumn("pred", F.lit(global_median))
        r = scored.select(
            F.mean(F.abs(F.col("pred") - F.col("duration_min"))).alias("mae"),
            F.sqrt(F.mean(F.pow(F.col("pred") - F.col("duration_min"), 2))).alias("rmse"),
        ).first()
        print(f"  {label:<32} MAE {r.mae:6.2f}   RMSE {r.rmse:6.2f}")

    title("Couverture des paires de zones (oct.–nov.)")
    pairs = train.groupBy("pu_zone_id", "do_zone_id").count()
    show(pairs.select(
        F.count("*").alias("paires_vues"),
        F.sum((F.col("count") < 10).cast("int")).alias("paires_moins_de_10"),
        F.sum((F.col("count") < 30).cast("int")).alias("paires_moins_de_30"),
    ), 1)
    seen = test.join(pairs.filter(F.col("count") >= 30), ["pu_zone_id", "do_zone_id"], "left_semi").count()
    print(f"  trajets de déc. dont la paire a ≥ 30 trajets en oct.–nov. : {seen * 100 / test.count():.2f} %")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--fraction", type=float, default=1.0, help="part des lignes lues (1.0 = tout)")
    args = parser.parse_args()

    spark = get_spark("T0.6-exploration", delta="off")
    spark.sparkContext.setLogLevel("WARN")

    raw = load_raw(spark, args.fraction).cache()
    total = raw.count()
    title(f"Lignes brutes oct.–déc. 2024 : {total}")
    show(raw.groupBy(F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("mois_depart")).count().orderBy("mois_depart"), 20)

    valid, rejected = split_valid(add_duration(standardize(raw)), BATCH_PERIOD)
    valid = valid.withColumn("pickup_date", F.to_date("pickup_ts")).cache()
    rejects_report(rejected.unionByName(valid.drop("pickup_date").withColumn(REJECT_REASON, F.lit(None).cast("string"))), total)

    negative_amounts_report(raw)

    raw_valid = raw.filter(
        (F.col("total_amount").isNull() | (F.col("total_amount") >= 0))
        & F.col("tpep_pickup_datetime").between(F.lit("2024-10-01"), F.lit("2025-01-01"))
    )
    valid_report(valid, raw_valid)
    predictive_power_report(valid)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
