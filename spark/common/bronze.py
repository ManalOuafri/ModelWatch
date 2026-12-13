"""Table Bronze des trajets, commune au batch et au streaming (T1.4).

`bronze.trips` est interne au bloc M (pas dans le contrat du §2) : seule l'entrée de Silver
(spark/common/cleaning.py) la lit. Elle garde les données sans perte et sans correction :
  - les 20 colonnes TLC avec leurs noms d'origine (ex. tpep_pickup_datetime), horodatages
    en TIMESTAMP_NTZ = heure locale de New York, comme dans les Parquet ;
    `cbd_congestion_fee` (péage de Manhattan, depuis le 05/01/2025) est nulle en 2024 ;
  - `_source` (« batch » ou « stream ») et `_ingestion_ts`, attendues par `to_silver` ;
  - du lignage : `_source_file` (batch), `_op`, `_replay_id`, `_kafka_offset` (streaming).

Partitionnée par `_source` : le batch remplace sa partition (replaceWhere) pendant que le
streaming ajoute dans la sienne, sans conflit Delta.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DataType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from spark.common.contracts import lakehouse_root
from spark.common.session import require_timezone

#: Colonnes TLC brutes (noms et types des Parquet yellow_tripdata, 2024 et 2025).
TLC_COLUMNS = StructType(
    [
        StructField("VendorID", IntegerType()),
        StructField("tpep_pickup_datetime", TimestampNTZType()),
        StructField("tpep_dropoff_datetime", TimestampNTZType()),
        StructField("passenger_count", LongType()),
        StructField("trip_distance", DoubleType()),
        StructField("RatecodeID", LongType()),
        StructField("store_and_fwd_flag", StringType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", LongType()),
        StructField("fare_amount", DoubleType()),
        StructField("extra", DoubleType()),
        StructField("mta_tax", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("tolls_amount", DoubleType()),
        StructField("improvement_surcharge", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("congestion_surcharge", DoubleType()),
        StructField("Airport_fee", DoubleType()),
        StructField("cbd_congestion_fee", DoubleType()),
    ]
)

#: Colonnes techniques : les deux premières sont celles du contrat Silver.
LINEAGE_COLUMNS = StructType(
    [
        StructField("_source", StringType()),
        StructField("_ingestion_ts", TimestampType()),
        StructField("_source_file", StringType()),  # batch : nom du Parquet
        StructField("_op", StringType()),  # streaming : c = insertion, r = snapshot, u, d
        StructField("_replay_id", LongType()),  # streaming : clé de trips_2025
        StructField("_kafka_offset", LongType()),  # streaming : position dans le topic
    ]
)

BRONZE_TRIPS = StructType([*TLC_COLUMNS.fields, *LINEAGE_COLUMNS.fields])
PARTITION_COLUMN = "_source"

DEFAULT_TOPIC = "modelwatch.public.trips_2025"


def bronze_path() -> str:
    return f"{lakehouse_root()}/bronze/trips"


def checkpoint_path(job: str) -> str:
    """Checkpoint d'un job streaming, à côté de ceux de H (lakehouse/_checkpoints/<job>)."""
    return f"{lakehouse_root()}/_checkpoints/{job}"


# ---------------------------------------------------------------------------
# Mise au schéma Bronze
# ---------------------------------------------------------------------------


def conform(df: DataFrame) -> DataFrame:
    """Sélectionne les colonnes de BRONZE_TRIPS dans l'ordre, typées ; les absentes valent null.

    Une colonne inconnue fait échouer le job : la TLC a ajouté une colonne (comme
    cbd_congestion_fee en 2025) et il faut l'ajouter ici plutôt que la perdre en silence.
    """
    expected = set(BRONZE_TRIPS.fieldNames())
    unknown = [c for c in df.columns if c not in expected]
    if unknown:
        raise ValueError(f"Colonnes inconnues de Bronze (à ajouter dans spark/common/bronze.py) : {unknown}")
    return df.select(
        *[
            (F.col(f.name) if f.name in df.columns else F.lit(None)).cast(f.dataType).alias(f.name)
            for f in BRONZE_TRIPS.fields
        ]
    )


# ---------------------------------------------------------------------------
# Batch : Parquet TLC
# ---------------------------------------------------------------------------


def from_parquet(raw: DataFrame) -> DataFrame:
    """Parquet TLC lus par spark.read.parquet -> lignes Bronze (`_source` = batch)."""
    require_timezone(raw.sparkSession)
    return conform(
        raw.withColumn("_source", F.lit("batch"))
        .withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_name"))
    )


# ---------------------------------------------------------------------------
# Streaming : messages Debezium lus dans Kafka
# ---------------------------------------------------------------------------


def debezium_name(tlc_name: str) -> str:
    """Nom de la colonne dans PostgreSQL / Debezium : le nom TLC en minuscules (schema.sql)."""
    return tlc_name.lower()


def _debezium_type(dtype: DataType) -> DataType:
    # Debezium envoie les timestamp sans fuseau en microsecondes depuis 1970 (MicroTimestamp).
    return LongType() if isinstance(dtype, TimestampNTZType) else dtype


#: Ligne de trips_2025 telle que Debezium l'écrit dans `before` / `after`.
DEBEZIUM_ROW = StructType(
    [StructField("replay_id", LongType())]
    + [StructField(debezium_name(f.name), _debezium_type(f.dataType)) for f in TLC_COLUMNS.fields]
)

#: Enveloppe d'un message Debezium (JSON sans schéma, voir ingestion/connectors/trips_2025.json).
DEBEZIUM_ENVELOPE = StructType(
    [
        StructField("before", DEBEZIUM_ROW),
        StructField("after", DEBEZIUM_ROW),
        StructField("op", StringType()),
    ]
)


def micros_to_ntz(column: Column) -> Column:
    """Microsecondes depuis 1970 -> TIMESTAMP_NTZ, sans conversion de fuseau.

    Debezium encode l'heure locale de New York « comme si c'était UTC » : on remet les
    mêmes chiffres. Division décimale exacte (timestampadd déborde au-delà de 2^31 µs).
    """
    seconds = column.cast("decimal(18,0)") / F.lit(1_000_000)
    return F.expr("TIMESTAMP_NTZ'1970-01-01 00:00:00'") + F.make_dt_interval(
        F.lit(0), F.lit(0), F.lit(0), seconds
    )


def from_debezium(kafka: DataFrame) -> DataFrame:
    """DataFrame lu par la source Kafka (value, offset, …) -> lignes Bronze (`_source` = stream).

    Tous les événements sont gardés (Bronze sans perte) ; le choix des opérations utiles
    (c et r) se fait à l'entrée de Silver. Pour une suppression (`d`), `after` est nul :
    on garde alors les valeurs de `before`.
    """
    require_timezone(kafka.sparkSession)
    event = F.from_json(F.col("value").cast("string"), DEBEZIUM_ENVELOPE)
    parsed = kafka.select(
        event.alias("event"), F.col("offset").alias("_kafka_offset")
    ).select(
        F.coalesce(F.col("event.after"), F.col("event.before")).alias("row"),
        F.col("event.op").alias("_op"),
        "_kafka_offset",
    )
    tlc = []
    for field in TLC_COLUMNS.fields:
        value = F.col(f"row.{debezium_name(field.name)}")
        if isinstance(field.dataType, TimestampNTZType):
            value = micros_to_ntz(value)
        tlc.append(value.alias(field.name))
    return conform(
        parsed.select(
            *tlc,
            F.lit("stream").alias("_source"),
            F.current_timestamp().alias("_ingestion_ts"),
            F.col("row.replay_id").alias("_replay_id"),
            "_op",
            "_kafka_offset",
        )
    )
