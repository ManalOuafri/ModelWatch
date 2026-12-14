"""Réconciliation Gold : silver.trips (batch + stream) -> gold.trips, et dim.zones (T2.1).

    docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/gold/reconcile.py

Architecture Lambda : les deux chemins se rejoignent ici.
  - Frontière au 01/01/2025 (début de STREAM_PERIOD) : avant, seuls les trajets `batch`
    comptent ; à partir de cette date, seuls les trajets `stream`. Silver respecte déjà ces
    périodes ; Gold l'impose aussi (si le batch recevait un jour des fichiers 2025, il ne
    créerait pas de doublon avec le temps réel).
  - MERGE Delta sur trip_id : nouveau trajet -> insertion ; trajet modifié (une colonne au
    moins a changé) -> mise à jour. Trajet absent de Silver (ex. passé en quarantaine après
    l'ajout d'une règle) -> suppression, faite à part pour ne pas réécrire toute la table.
    Gold reste égale à Silver réconciliée.
  - Idempotent : relancer sans changement dans Silver n'écrit aucun fichier (0 insertion,
    0 mise à jour, 0 suppression). Les métriques sont affichées à chaque passage.

dim.zones : référentiel des 265 zones (data/raw/taxi_zone_lookup.csv), réécrit à chaque passage.
Code de sortie ≠ 0 en cas d'erreur.
"""

import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.common.cleaning import STREAM_PERIOD
from spark.common.contracts import (
    GOLD_TRIPS,
    ZONE_MAX,
    ZONE_MIN,
    check_schema,
    get_contract,
    table_path,
)
from spark.common.session import get_spark

FRONTIER = STREAM_PERIOD[0]  # 2025-01-01 : début du chemin temps réel
ZONES_CSV = "data/raw/taxi_zone_lookup.csv"
KEYS = ("pickup_date", "trip_id")  # pickup_date : déduit du trajet, sert à cibler les partitions
PARTITIONS = list(get_contract("gold.trips").partition_by)


def log(msg: str) -> None:
    print(f"[reconcile] {msg}", flush=True)


# ---------------------------------------------------------------------------
# dim.zones
# ---------------------------------------------------------------------------


def build_zones(spark: SparkSession) -> None:
    """CSV TLC -> dim.zones (Delta). Même conversion que le repli du cube de H (build_cube.py)."""
    csv = spark.read.option("header", True).csv(ZONES_CSV)
    zones = check_schema(
        csv.select(
            F.col("LocationID").cast("int").alias("zone_id"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"),
            F.col("service_zone").alias("service_zone"),
        ),
        "dim.zones",
        check_nulls=True,
    )
    stats = zones.agg(F.count("*").alias("n"), F.countDistinct("zone_id").alias("ids"),
                      F.min("zone_id").alias("lo"), F.max("zone_id").alias("hi")).first()
    expected = ZONE_MAX - ZONE_MIN + 1
    if (stats.n, stats.ids, stats.lo, stats.hi) != (expected, expected, ZONE_MIN, ZONE_MAX):
        raise RuntimeError(f"{ZONES_CSV} : attendu les zones {ZONE_MIN}–{ZONE_MAX} une fois chacune, "
                           f"lu {stats.n} lignes, {stats.ids} identifiants de {stats.lo} à {stats.hi}")
    path = table_path("dim.zones")
    zones.write.format("delta").mode("overwrite").save(path)
    log(f"dim.zones : {stats.n} zones → {path}")


# ---------------------------------------------------------------------------
# gold.trips
# ---------------------------------------------------------------------------


def reconciled(silver: DataFrame) -> DataFrame:
    """Silver -> lignes de Gold : batch avant la frontière, stream à partir de la frontière."""
    batch = (F.col("_source") == "batch") & (F.col("pickup_date") < F.lit(FRONTIER))
    stream = (F.col("_source") == "stream") & (F.col("pickup_date") >= F.lit(FRONTIER))
    return silver.filter(batch | stream)


def ensure_table(spark: SparkSession, path: str) -> None:
    """Crée gold.trips vide (schéma du contrat) : le 1er passage est alors un MERGE comme les autres."""
    if not DeltaTable.isDeltaTable(spark, path):
        (spark.createDataFrame([], GOLD_TRIPS)
         .write.format("delta").partitionBy(*PARTITIONS).save(path))
        log(f"gold.trips créée (vide) : {path}")


def table_version(spark: SparkSession, path: str) -> int:
    return DeltaTable.forPath(spark, path).history(1).first()["version"]


def last_merge_metrics(spark: SparkSession, path: str) -> dict:
    last = DeltaTable.forPath(spark, path).history(1).select("version", "operation", "operationMetrics").first()
    if last.operation != "MERGE":
        raise RuntimeError(f"dernière opération de gold.trips : {last.operation}, MERGE attendu")
    return dict(last.operationMetrics)


def delete_gone(spark: SparkSession, source: DataFrame, path: str) -> int:
    """Supprime de Gold les trajets qui ne sont plus dans Silver ; retourne leur nombre.

    Fait à part (anti-jointure puis MERGE ciblé) : une clause whenNotMatchedBySource dans le
    MERGE principal ferait réécrire toute la table à chaque passage, même sans changement.
    """
    gold = spark.read.format("delta").load(path)
    gone = gold.join(source.select(*KEYS), list(KEYS), "left_anti").select(*KEYS).persist()
    n_gone = gone.count()
    if n_gone:
        on = " AND ".join(f"t.{k} = g.{k}" for k in KEYS)
        DeltaTable.forPath(spark, path).alias("t").merge(gone.alias("g"), on).whenMatchedDelete().execute()
    gone.unpersist()
    return n_gone


def changed_rows(spark: SparkSession, source: DataFrame, path: str) -> DataFrame:
    """Lignes de la source absentes de Gold à l'identique (nouveaux trajets ou trajets modifiés).

    Comparaison sur toutes les colonnes, nulls compris (eqNullSafe). Delta choisit les fichiers à
    réécrire d'après la seule condition de jointure : donner au MERGE toute la source ferait
    réécrire toute la table, même sans changement.
    """
    gold = spark.read.format("delta").load(path)
    same = [source[c].eqNullSafe(gold[c]) for c in GOLD_TRIPS.fieldNames()]
    cond = same[0]
    for c in same[1:]:
        cond = cond & c
    return source.join(gold, cond, "left_anti")


def merge_into_gold(spark: SparkSession, source: DataFrame, path: str) -> dict:
    """MERGE sur trip_id des seules lignes nouvelles ou modifiées. Rien à écrire -> pas de MERGE."""
    changes = changed_rows(spark, source, path).persist()
    n_changes = changes.count()
    if n_changes == 0:
        changes.unpersist()
        return {"numTargetRowsInserted": 0, "numTargetRowsUpdated": 0,
                "numTargetFilesAdded": 0, "numTargetFilesRemoved": 0}
    on = " AND ".join(f"t.{k} = s.{k}" for k in KEYS)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(changes.alias("s"), on)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    changes.unpersist()
    return last_merge_metrics(spark, path)


def main() -> int:
    spark = get_spark("reconcile")
    build_zones(spark)

    silver = check_schema(spark.read.format("delta").load(table_path("silver.trips")), "silver.trips")
    source = check_schema(reconciled(silver), "gold.trips").persist()
    n_silver, n_source = silver.count(), source.count()
    by_source = {r["_source"]: r["count"] for r in source.groupBy("_source").count().collect()}
    log(f"silver.trips={n_silver} · réconciliées={n_source} {by_source} · "
        f"hors frontière (ignorées)={n_silver - n_source} · frontière {FRONTIER}")

    path = table_path("gold.trips")
    ensure_table(spark, path)
    v0 = table_version(spark, path)
    n_gone = delete_gone(spark, source, path)
    m = merge_into_gold(spark, source, path)
    log("insérées={} · mises à jour={} · supprimées={} · fichiers +{} −{} · version Delta {} → {}".format(
        m.get("numTargetRowsInserted"), m.get("numTargetRowsUpdated"), n_gone,
        m.get("numTargetFilesAdded"), m.get("numTargetFilesRemoved"), v0, table_version(spark, path)))

    # Relecture : contrat (nulls compris), même nombre de lignes que la source, trip_id unique.
    gold = check_schema(spark.read.format("delta").load(path), "gold.trips", check_nulls=True)
    n_gold, n_ids = gold.count(), gold.select("trip_id").distinct().count()
    if n_gold != n_source:
        raise RuntimeError(f"gold.trips : {n_gold} lignes, {n_source} attendues")
    if n_ids != n_gold:
        raise RuntimeError(f"gold.trips : {n_gold - n_ids} trip_id en double")
    late = gold.filter((F.col("_source") == "batch") & (F.col("pickup_date") >= F.lit(FRONTIER))).count()
    early = gold.filter((F.col("_source") == "stream") & (F.col("pickup_date") < F.lit(FRONTIER))).count()
    if late or early:
        raise RuntimeError(f"frontière non respectée : {late} batch ≥ {FRONTIER}, {early} stream < {FRONTIER}")
    log(f"OK : gold.trips = {n_gold} lignes, trip_id unique, frontière respectée, check_schema passe")
    source.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
