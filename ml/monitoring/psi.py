"""PSI (Population Stability Index) de la durée des trajets (T1.8, T2.5).

Mesure de la dérive : on compare, pour chaque heure × zone, la distribution des durées
réelles (`actual_min`) à celle de la période d'entraînement du modèle (la « référence 2024 »).
  - 10 classes = déciles de la durée sur toute la référence ;
  - référence par zone de départ × tranche de 3 h (le trafic de 3 h et de 17 h n'est pas
    comparable) ; zone 0 = toutes zones ; repli sur la zone 0 si la zone a moins de
    MIN_REFERENCE_TRIPS trajets dans la tranche ;
  - PSI = Σ (a − e) · ln(a / e), proportions planchers à EPSILON ; null si la fenêtre a
    moins de MIN_TRIPS_PSI durées connues (trop peu pour une distribution).
Repères usuels : < 0,1 stable · 0,1–0,25 à surveiller · > 0,25 dérive forte.

La référence est calculée à l'entraînement (artefact MLflow `psi_reference/` du run).
Pour un modèle entraîné avant ce module (duration_gbt-v1), la créer après coup :
    spark-submit --master 'local[6]' --driver-memory 2500m ml/monitoring/psi.py \
        --model-version duration_gbt-v1 --source raw
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from dataclasses import dataclass
from functools import reduce
from operator import add

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

N_BINS = 10
MIN_REFERENCE_TRIPS = 100
MIN_TRIPS_PSI = 30
EPSILON = 1e-4
HOUR_BUCKET_SIZE = 3
ARTIFACT = "psi_reference"
_EDGES_FILE = "edges.json"
_COUNTS_FILE = "counts.parquet"


@dataclass
class Reference:
    edges: list[float]  # bornes intérieures croissantes (N_BINS − 1 valeurs au plus)
    counts: DataFrame   # pu_zone_id (0 = toutes), hour_bucket, bin, n


def hour_bucket(ts: Column) -> Column:
    return (F.hour(ts) / HOUR_BUCKET_SIZE).cast("int")


def bin_index(value: Column, edges: list[float]) -> Column:
    """Classe 0..len(edges) : nombre de bornes strictement inférieures à la valeur."""
    return reduce(add, [(value > F.lit(e)).cast("int") for e in edges], F.lit(0))


def build_reference(trips: DataFrame, value_col: str = "duration_min") -> Reference:
    """Référence à partir des trajets de la période d'entraînement (colonnes silver.trips)."""
    qs = [i / N_BINS for i in range(1, N_BINS)]
    edges = sorted(set(trips.approxQuantile(value_col, qs, 0.001)))
    b = trips.select(
        "pu_zone_id",
        hour_bucket(F.col("pickup_ts")).alias("hour_bucket"),
        bin_index(F.col(value_col), edges).alias("bin"),
    )
    per_zone = b.groupBy("pu_zone_id", "hour_bucket", "bin").agg(F.count("*").alias("n"))
    all_zones = b.groupBy("hour_bucket", "bin").agg(F.count("*").alias("n")).withColumn("pu_zone_id", F.lit(0))
    return Reference(edges, per_zone.unionByName(all_zones))


def save_reference(ref: Reference, directory: str) -> None:
    os.makedirs(directory, exist_ok=True)
    ref.counts.toPandas().to_parquet(os.path.join(directory, _COUNTS_FILE), index=False)
    with open(os.path.join(directory, _EDGES_FILE), "w", encoding="utf-8") as f:
        json.dump({"edges": ref.edges, "n_bins": N_BINS, "hour_bucket_size": HOUR_BUCKET_SIZE}, f, indent=2)


def load_reference(spark: SparkSession, directory: str) -> Reference:
    import pandas as pd

    with open(os.path.join(directory, _EDGES_FILE), encoding="utf-8") as f:
        edges = json.load(f)["edges"]
    counts = spark.createDataFrame(pd.read_parquet(os.path.join(directory, _COUNTS_FILE)))
    return Reference(edges, counts.select(F.col("pu_zone_id").cast("int"), F.col("hour_bucket").cast("int"),
                                          F.col("bin").cast("int"), F.col("n").cast("long")))


def _reference_proportions(ref: Reference) -> DataFrame:
    """Proportions attendues par (zone, tranche, classe), toutes classes présentes (0 si absente)."""
    bins = ref.counts.sparkSession.range(len(ref.edges) + 1).select(F.col("id").cast("int").alias("bin"))
    totals = ref.counts.groupBy("pu_zone_id", "hour_bucket").agg(F.sum("n").alias("total"))
    return (
        totals.crossJoin(bins)
        .join(ref.counts, ["pu_zone_id", "hour_bucket", "bin"], "left")
        .select("pu_zone_id", "hour_bucket", "bin", "total",
                (F.coalesce(F.col("n"), F.lit(0)) / F.col("total")).alias("p"))
    )


def psi_by_group(df: DataFrame, value_col: str, group_cols: list[str], ref: Reference) -> DataFrame:
    """PSI de `value_col` par groupe -> group_cols + psi (groupes d'au moins MIN_TRIPS_PSI valeurs).

    `df` doit contenir hour_bucket et group_cols, qui doivent inclure pu_zone_id (0 accepté).
    """
    if "pu_zone_id" not in group_cols:
        raise ValueError("group_cols doit contenir pu_zone_id")
    nb = len(ref.edges) + 1
    obs = (
        df.filter(F.col(value_col).isNotNull())
        .withColumn("bin", bin_index(F.col(value_col), ref.edges))
        .groupBy(*group_cols, "pu_zone_id", "hour_bucket", "bin").agg(F.count("*").alias("n"))
    )
    keys = list(dict.fromkeys([*group_cols, "pu_zone_id", "hour_bucket"]))
    totals = obs.groupBy(*keys).agg(F.sum("n").alias("tot")).filter(F.col("tot") >= MIN_TRIPS_PSI)
    bins = df.sparkSession.range(nb).select(F.col("id").cast("int").alias("bin"))
    grid = totals.crossJoin(bins).join(obs, [*keys, "bin"], "left")

    props = _reference_proportions(ref)
    zone_ref = props.filter(F.col("total") >= MIN_REFERENCE_TRIPS).select(
        "pu_zone_id", "hour_bucket", "bin", F.col("p").alias("p_zone"))
    all_ref = props.filter(F.col("pu_zone_id") == 0).select("hour_bucket", "bin", F.col("p").alias("p_all"))

    a = F.greatest(F.coalesce(F.col("n"), F.lit(0)) / F.col("tot"), F.lit(EPSILON))
    e = F.greatest(F.coalesce(F.col("p_zone"), F.col("p_all"), F.lit(0.0)), F.lit(EPSILON))
    return (
        grid.join(F.broadcast(zone_ref), ["pu_zone_id", "hour_bucket", "bin"], "left")
        .join(F.broadcast(all_ref), ["hour_bucket", "bin"], "left")
        .groupBy(*keys).agg(F.sum((a - e) * F.log(a / e)).alias("psi"))
        .select(*group_cols, "psi")
    )


# ---------------------------------------------------------------------------
# Création après coup de la référence d'un modèle déjà enregistré
# ---------------------------------------------------------------------------


def main() -> int:
    from ml.data import load_trips, log
    from ml.registry import resolve_model, setup_mlflow
    from spark.common.session import get_spark

    p = argparse.ArgumentParser(description="Crée l'artefact psi_reference d'un modèle déjà enregistré")
    p.add_argument("--model-version", required=True, help="ex. duration_gbt-v1")
    p.add_argument("--source", default="auto", help="données couvrant la période d'entraînement du modèle")
    args = p.parse_args()

    spark = get_spark("psi_reference")
    spark.sparkContext.setLogLevel("WARN")
    mlflow = setup_mlflow()
    ref_model = resolve_model(mlflow, args.model_version)
    params = mlflow.tracking.MlflowClient().get_run(ref_model.run_id).data.params
    start, end = params["train_start"], params["train_end"]

    trips, source, path = load_trips(spark, args.source)
    period = trips.filter(F.col("pickup_date").between(F.lit(start), F.lit(end)))
    days = period.select("pickup_date").distinct().count()
    log("psi", f"{ref_model.model_version} · période d'entraînement {start} → {end} · source {source} ({days} jours)")
    if days == 0:
        raise RuntimeError(f"la source {source} ne couvre pas la période {start} → {end}")

    ref = build_reference(period)
    with tempfile.TemporaryDirectory() as tmp:
        save_reference(ref, tmp)
        mlflow.tracking.MlflowClient().log_artifacts(ref_model.run_id, tmp, ARTIFACT)
    log("psi", f"référence écrite dans le run {ref_model.run_id} : déciles {[round(x, 2) for x in ref.edges]}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
