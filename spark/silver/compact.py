"""Compactage des petits fichiers écrits par le chemin temps réel (T2.2).

    docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/silver/compact.py [--vacuum]

Chaque micro-lot du streaming écrit ses propres fichiers : sur janvier–février 2025, Bronze
en a 275 de 136 Ko en moyenne, la quarantaine 57 de 20 Ko. Beaucoup de petits fichiers
ralentissent les lectures (une tâche Spark et une entrée du journal Delta par fichier).
`OPTIMIZE` les regroupe, partition par partition, sans changer les données :
  - bronze.trips, partition `_source = 'stream'` ;
  - silver.trips, partitions à partir du 01/01/2025 (début du chemin temps réel) ;
  - quarantaine, partition `_source = 'stream'`.
La partie batch n'est pas concernée : elle est déjà écrite en gros fichiers.

Sûr pendant que le streaming tourne :
  - les commits d'OPTIMIZE ne changent pas les données (`dataChange = false`) : les jobs qui
    lisent ces tables en flux (Silver, scoring de H) les ignorent ;
  - si un MERGE du streaming touche au même moment les mêmes fichiers de Silver, Delta refuse
    l'une des deux opérations : le compactage sort en erreur (le relancer), ou le service
    temps réel redémarre seul et refait son micro-lot depuis son checkpoint, sans doublon.
Contrôle : nombre de lignes identique avant et après, et contrat de silver.trips vérifié.
Idempotent : relancé juste après, il ne trouve plus rien à regrouper.

Les fichiers remplacés restent sur disque (voyage dans le temps Delta). `--vacuum` supprime
ceux qui ont plus de 7 jours (rétention par défaut de Delta, jamais réduite ici : un job en
retard pourrait encore en avoir besoin). Code de sortie ≠ 0 en cas d'erreur.
"""

import argparse
import sys

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.common.bronze import bronze_path
from spark.common.cleaning import STREAM_PERIOD
from spark.common.contracts import check_schema, table_path
from spark.common.quarantine import quarantine_path
from spark.common.session import get_spark

# (nom affiché, chemin Delta, partitions du chemin temps réel, table du contrat ou None)
TARGETS = (
    ("bronze.trips", bronze_path, "_source = 'stream'", None),
    ("silver.trips", lambda: table_path("silver.trips"), f"pickup_date >= '{STREAM_PERIOD[0]}'", "silver.trips"),
    ("silver.quarantine", quarantine_path, "_source = 'stream'", None),
)


def log(message: str) -> None:
    print(f"[compact] {message}", flush=True)


def snapshot(spark: SparkSession, path: str, where: str) -> tuple[int, int]:
    """(lignes, fichiers) de la partie `where` de la table, dans sa version actuelle."""
    df = spark.read.format("delta").load(path).where(where)
    # Une ligne par fichier lu (`inputFiles()` listerait toute la table, pas seulement `where`).
    per_file = df.groupBy(F.input_file_name().alias("file")).count()
    r = per_file.agg(F.sum("count").alias("rows"), F.count("*").alias("files")).first()
    return r.rows or 0, r.files


def compact(spark: SparkSession, name: str, path: str, where: str, contract: str | None) -> None:
    rows_before, files_before = snapshot(spark, path, where)
    metrics = DeltaTable.forPath(spark, path).optimize().where(where).executeCompaction()
    m = metrics.select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
    rows_after, files_after = snapshot(spark, path, where)
    if rows_after != rows_before:
        raise RuntimeError(f"{name} : {rows_before} lignes avant, {rows_after} après le compactage")
    if contract:
        check_schema(spark.read.format("delta").load(path), contract)
    log(f"{name} ({where}) : {files_before} → {files_after} fichiers "
        f"(+{m.numFilesAdded} −{m.numFilesRemoved}) · {rows_after} lignes inchangées")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--vacuum", action="store_true",
                        help="supprimer ensuite les fichiers remplacés depuis plus de 7 jours")
    args = parser.parse_args()

    spark = get_spark("compact")
    for name, path_of, where, contract in TARGETS:
        path = path_of()
        compact(spark, name, path, where, contract)
        if args.vacuum:
            DeltaTable.forPath(spark, path).vacuum()  # rétention par défaut : 168 h
            log(f"{name} : VACUUM fait (fichiers remplacés depuis plus de 7 jours supprimés)")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
