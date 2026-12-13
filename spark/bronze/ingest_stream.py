"""Bronze streaming : topic Debezium modelwatch.public.trips_2025 -> bronze.trips,
partition `_source = stream` (T1.4).

Tourne en continu comme service Docker (profil `streaming`, D-07), en local[1] pour ne pas
prendre les cœurs du cluster aux jobs batch :

    docker compose -f docker/compose.core.yml --profile streaming up -d bronze-stream

À la main (ex. pour traiter ce qui est déjà dans le topic puis s'arrêter) :

    docker compose -f docker/compose.core.yml exec spark-master \
        spark-submit --master local[1] spark/bronze/ingest_stream.py --available-now

Exactly-once grâce au checkpoint (lakehouse/_checkpoints/bronze_stream) et au puits Delta :
un redémarrage reprend au dernier offset Kafka écrit, sans perte ni doublon. Tous les
événements Debezium sont gardés (spark/common/bronze.py). Code de sortie ≠ 0 en cas d'erreur.
"""

import argparse
import os
import sys

from spark.common.bronze import (
    DEFAULT_TOPIC,
    PARTITION_COLUMN,
    bronze_path,
    checkpoint_path,
    from_debezium,
)
from spark.common.session import get_spark

CHECKPOINT = "bronze_stream"


def log(msg: str) -> None:
    print(f"[ingest_stream] {msg}", flush=True)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--topic", default=DEFAULT_TOPIC)
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--trigger-seconds", type=int, default=10, help="intervalle entre micro-lots")
    p.add_argument("--max-offsets", type=int, default=50_000, help="messages Kafka max par micro-lot")
    p.add_argument("--available-now", action="store_true",
                   help="traite ce qui est déjà dans le topic puis s'arrête (tests)")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    path, checkpoint = bronze_path(), checkpoint_path(CHECKPOINT)
    spark = get_spark("bronze_stream")
    log(f"topic={args.topic} bootstrap={args.bootstrap} destination={path} checkpoint={checkpoint}")

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")  # seulement au 1er démarrage : ensuite, le checkpoint
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
    )
    writer = (
        from_debezium(kafka)
        .writeStream.format("delta")
        .outputMode("append")
        .partitionBy(PARTITION_COLUMN)
        .option("checkpointLocation", checkpoint)
        .queryName("bronze_stream")
    )
    writer = writer.trigger(availableNow=True) if args.available_now \
        else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
    query = writer.start(path)

    # Arrêt (docker stop, Ctrl-C) : le signal va à la JVM de spark-submit, qui coupe la
    # requête ; le micro-lot en cours est abandonné puis refait au redémarrage (checkpoint).
    query.awaitTermination()
    if query.exception():
        raise RuntimeError(f"requête streaming en échec : {query.exception()}")
    progress = query.lastProgress
    log(f"arrêt : dernier micro-lot {progress['batchId'] if progress else '-'}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
