"""Test du socle Spark (T0.5) : écrit puis relit une table Delta sur le cluster.

    docker compose -f docker/compose.core.yml exec spark-master \
        spark-submit docker/spark/smoke_delta.py

Idempotent (la table de test est écrasée à chaque lancement) ; code de sortie ≠ 0
si quelque chose ne va pas.
"""

import sys

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.common.contracts import TIMEZONE, lakehouse_root

N = 1000


def main() -> int:
    spark = SparkSession.builder.appName("smoke_delta").getOrCreate()
    path = f"{lakehouse_root()}/_smoke/delta_test"
    print(f"[smoke] master={spark.sparkContext.master} python={sys.version.split()[0]} "
          f"spark={spark.version} path={path}")

    tz = spark.conf.get("spark.sql.session.timeZone")
    if tz != TIMEZONE:
        print(f"[smoke] ERREUR : fuseau {tz}, attendu {TIMEZONE}")
        return 1

    # 4 partitions pour que le travail parte bien sur les exécuteurs du worker.
    df = spark.range(N, numPartitions=4).withColumn("part", F.col("id") % 3)
    df.write.format("delta").mode("overwrite").partitionBy("part").save(path)

    back = spark.read.format("delta").load(path)
    count, total = back.count(), back.agg(F.sum("id")).first()[0]
    version = DeltaTable.forPath(spark, path).history(1).first()["version"]
    print(f"[smoke] relu : {count} lignes, somme={total}, version Delta={version}")

    spark.stop()
    if count != N or total != N * (N - 1) // 2:
        print("[smoke] ERREUR : contenu relu différent de l'écrit")
        return 1
    print("[smoke] OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
