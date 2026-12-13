"""Bronze batch : Parquet TLC 2024 -> bronze.trips, partition `_source = batch` (T1.4).

Depuis la racine du repo, socle démarré :

    docker compose -f docker/compose.core.yml exec spark-master \
        spark-submit spark/bronze/ingest_batch.py [--input "data/raw/yellow_tripdata_2024-*.parquet"]

Données sans perte ni correction (spark/common/bronze.py) : le nettoyage se fait en Silver.
Idempotent : la partition batch est remplacée en entier (replaceWhere), la partition stream
n'est pas touchée. Vérifie à la fin que Bronze batch a autant de lignes que les fichiers.
Code de sortie ≠ 0 en cas d'erreur.
"""

import argparse
import glob
import os
import sys

import pyarrow.parquet as pq
from pyspark.sql import functions as F

from spark.common.bronze import PARTITION_COLUMN, bronze_path, from_parquet
from spark.common.cleaning import BATCH_PERIOD
from spark.common.session import get_spark


def log(msg: str) -> None:
    print(f"[ingest_batch] {msg}", flush=True)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--input", default="data/raw/yellow_tripdata_2024-*.parquet",
                   help="motif des Parquet TLC de la période batch")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    files = sorted(glob.glob(args.input))
    if not files:
        raise FileNotFoundError(f"aucun Parquet pour {args.input} (lancer scripts/download_data.sh)")
    # Nombre de lignes attendu, lu dans les métadonnées Parquet (indépendant de Spark).
    expected = {os.path.basename(f): pq.ParquetFile(f).metadata.num_rows for f in files}
    path = bronze_path()
    log(f"fichiers={list(expected)} lignes={sum(expected.values())} période={BATCH_PERIOD} destination={path}")

    spark = get_spark("bronze_batch")
    bronze = from_parquet(spark.read.parquet(*files))
    (
        bronze.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{PARTITION_COLUMN} = 'batch'")  # la partition stream reste intacte
        .partitionBy(PARTITION_COLUMN)
        .save(path)
    )

    # Relecture : une ligne de Bronze par ligne de fichier, fichier par fichier.
    written = {
        r["_source_file"]: r["count"]
        for r in spark.read.format("delta").load(path)
        .filter(F.col(PARTITION_COLUMN) == "batch")
        .groupBy("_source_file").count().collect()
    }
    for name, n in expected.items():
        log(f"  {name:<36} fichier={n:>9} bronze={written.get(name, 0):>9}")
    if written != expected:
        raise RuntimeError("Bronze batch ne correspond pas aux fichiers (lignes perdues ou en trop)")
    log(f"OK : {sum(written.values())} lignes dans la partition batch")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
