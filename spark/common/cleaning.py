"""Passage Bronze -> Silver, commun au batch et au streaming (T1.1).

Les deux chemins appellent la même fonction `to_silver` : c'est notre réponse à la
limite Lambda « logique dupliquée ». Chaque chemin ramène d'abord ses données au
format Bronze attendu ici :
  - les colonnes TLC brutes de RAW_COLUMNS (noms d'origine, ex. tpep_pickup_datetime),
    les timestamps en heure locale de New York (TIMESTAMP_NTZ ou timestamp) ;
  - `_source` (« batch » ou « stream ») et `_ingestion_ts` (arrivée dans Bronze).
Les autres colonnes (montants, cbd_congestion_fee, ...) sont ignorées.

La déduplication n'est pas faite par `to_silver` : en batch, `deduplicate` (ci-dessous) ;
en streaming, elle demande un watermark propre au job (T1.6).
"""

from __future__ import annotations

from datetime import date
from functools import reduce
from operator import and_

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, DoubleType, IntegerType, TimestampType

from spark.common.contracts import (
    SILVER_TRIPS,
    SOURCES,
    TRIP_ID_SEPARATOR,
    TRIP_ID_TS_FORMAT,
    ZONE_MAX,
    ZONE_MIN,
    check_schema,
)
from spark.common.session import require_timezone

# ---------------------------------------------------------------------------
# Constantes : colonnes brutes, seuils et périodes
# ---------------------------------------------------------------------------

#: Colonne TLC brute -> (colonne du contrat, type du contrat).
RAW_COLUMNS: dict[str, tuple[str, DataType]] = {
    "VendorID": ("vendor_id", IntegerType()),
    "tpep_pickup_datetime": ("pickup_ts", TimestampType()),
    "tpep_dropoff_datetime": ("dropoff_ts", TimestampType()),
    "PULocationID": ("pu_zone_id", IntegerType()),
    "DOLocationID": ("do_zone_id", IntegerType()),
    "passenger_count": ("passenger_count", IntegerType()),
    "trip_distance": ("trip_distance_mi", DoubleType()),
}
TECHNICAL_COLUMNS = ("_source", "_ingestion_ts")

#: Colonnes brutes utilisées seulement par les règles (gardées dans la quarantaine,
#: jamais écrites dans Silver).
RULE_COLUMNS: dict[str, DataType] = {"total_amount": DoubleType()}

#: Durée acceptée en minutes (bornes incluses). Reprise par la suite GE (T1.5).
DURATION_MIN_MINUTES = 1.0
DURATION_MAX_MINUTES = 180.0

#: Vitesses (D-05, proposées par H, acceptées le 13/12). Reprises par la suite GE.
SPEED_MAX_MPH = 80.0  # au-delà : erreur de compteur ou de distance (vitesse_aberrante)
IDLE_MIN_MINUTES = 60.0  # trajet de plus d'une heure…
IDLE_MAX_MPH = 1.0  # … à moins de 1 mph : compteur resté allumé (trajet_immobile)

#: Périodes de chaque chemin (bornes incluses, date de départ du trajet).
#: Frontière batch / speed au 01/01/2025 (§0).
Period = tuple[date, date]
BATCH_PERIOD: Period = (date(2024, 10, 1), date(2024, 12, 31))
STREAM_PERIOD: Period = (date(2025, 1, 1), date(2025, 2, 28))

REJECT_REASON = "_reject_reason"

#: Colonnes qui ne doivent jamais être nulles à l'entrée de Silver (règle colonne_obligatoire_nulle).
REQUIRED_COLUMNS = ("pickup_ts", "dropoff_ts", "pu_zone_id", "do_zone_id", "trip_distance_mi",
                    "_source", "_ingestion_ts")


# ---------------------------------------------------------------------------
# 1. Standardisation : noms et types du contrat
# ---------------------------------------------------------------------------


def standardize(bronze: DataFrame) -> DataFrame:
    """Renomme et type les colonnes TLC brutes selon le contrat.

    TIMESTAMP_NTZ -> timestamp : la session étant en America/New_York, l'heure
    locale est conservée telle quelle (§2.1). int64 -> int pour passenger_count.
    """
    missing = [c for c in (*RAW_COLUMNS, *RULE_COLUMNS, *TECHNICAL_COLUMNS) if c not in bronze.columns]
    if missing:
        raise ValueError(f"Colonnes Bronze manquantes : {', '.join(missing)}")
    return bronze.select(
        *[F.col(raw).cast(dtype).alias(name) for raw, (name, dtype) in RAW_COLUMNS.items()],
        *[F.col(c).cast(dtype).alias(c) for c, dtype in RULE_COLUMNS.items()],
        F.col("_source").cast("string").alias("_source"),
        F.col("_ingestion_ts").cast("timestamp").alias("_ingestion_ts"),
    )


# ---------------------------------------------------------------------------
# 2. Durée du trajet
# ---------------------------------------------------------------------------


def add_duration(df: DataFrame) -> DataFrame:
    """duration_min = (dropoff_ts - pickup_ts) en minutes (double).

    Limite connue : TLC donne l'heure locale ; un trajet qui traverse le changement
    d'heure (ex. 03/11/2024 entre 1 h et 2 h) a une durée faussée d'une heure.
    """
    seconds = F.col("dropoff_ts").cast("double") - F.col("pickup_ts").cast("double")
    return df.withColumn("duration_min", seconds / 60.0)


def speed_mph() -> Column:
    """Vitesse moyenne en mph ; nulle si la durée n'est pas positive (cas traité par duree_hors_1_180)."""
    return F.when(F.col("duration_min") > 0, F.col("trip_distance_mi") / (F.col("duration_min") / 60.0))


# ---------------------------------------------------------------------------
# 3. Règles de validation (une seule définition pour Silver, la quarantaine et GE)
# ---------------------------------------------------------------------------


def validation_rules(period: Period) -> dict[str, Column]:
    """Règles nommées, dans l'ordre d'évaluation : chaque Column vaut True si la ligne est valide.

    Règles de base de T1.5, `montant_negatif` (T1.1) et les deux règles de vitesse de H
    (D-05). La suite Great Expectations (quality/great_expectations/) reprend les mêmes
    seuils : une règle ajoutée ici doit l'être aussi là-bas (un test le vérifie).
    """
    start, end = period
    return {
        "colonne_obligatoire_nulle": reduce(and_, [F.col(c).isNotNull() for c in REQUIRED_COLUMNS]),
        "source_inconnue": F.col("_source").isin(*SOURCES),
        # Montant négatif = écriture d'annulation/remboursement d'un trajet déjà présent
        # (même trip_id), pas un nouveau trajet. Montant absent : pas une annulation.
        "montant_negatif": F.col("total_amount").isNull() | (F.col("total_amount") >= 0),
        "zone_hors_1_265": F.col("pu_zone_id").between(ZONE_MIN, ZONE_MAX)
        & F.col("do_zone_id").between(ZONE_MIN, ZONE_MAX),
        "date_hors_periode": F.to_date("pickup_ts").between(F.lit(start), F.lit(end)),
        "depart_apres_arrivee": F.col("pickup_ts") < F.col("dropoff_ts"),
        "distance_negative": F.col("trip_distance_mi") >= 0,
        "duree_hors_1_180": F.col("duration_min").between(DURATION_MIN_MINUTES, DURATION_MAX_MINUTES),
        # Vitesse nulle (durée ≤ 0 ou distance absente) : déjà rejetée par une règle précédente.
        "vitesse_aberrante": speed_mph().isNull() | (speed_mph() <= SPEED_MAX_MPH),
        "trajet_immobile": (F.col("duration_min") <= IDLE_MIN_MINUTES)
        | speed_mph().isNull()
        | (speed_mph() >= IDLE_MAX_MPH),
    }


def split_valid(df: DataFrame, period: Period) -> tuple[DataFrame, DataFrame]:
    """Sépare lignes valides et rejetées. Les rejetées portent `_reject_reason`
    (première règle non respectée, dans l'ordre de `validation_rules`).

    Les deux DataFrames partagent le même calcul : les mettre en cache si on lit les deux.
    """
    reason = F.lit(None).cast("string")
    for name, ok in reversed(list(validation_rules(period).items())):
        # Une règle qui vaut null (valeur manquante) compte comme non respectée.
        reason = F.when(~F.coalesce(ok, F.lit(False)), F.lit(name)).otherwise(reason)
    flagged = df.withColumn(REJECT_REASON, reason)
    valid = flagged.filter(F.col(REJECT_REASON).isNull()).drop(REJECT_REASON)
    rejected = flagged.filter(F.col(REJECT_REASON).isNotNull())
    return valid, rejected


# ---------------------------------------------------------------------------
# 4. Identifiant de trajet (§2.1) — seul endroit du projet où il est calculé
# ---------------------------------------------------------------------------


def trip_id_column(salt: str) -> Column:
    """sha256(concat_ws("|", sel, coalesce(vendor_id, ""), pickup, dropoff, pu, do)) en hexadécimal."""
    return F.sha2(
        F.concat_ws(
            TRIP_ID_SEPARATOR,
            F.lit(salt),
            F.coalesce(F.col("vendor_id").cast("string"), F.lit("")),
            F.date_format("pickup_ts", TRIP_ID_TS_FORMAT),
            F.date_format("dropoff_ts", TRIP_ID_TS_FORMAT),
            F.col("pu_zone_id").cast("string"),
            F.col("do_zone_id").cast("string"),
        ),
        256,
    )


def add_trip_id(df: DataFrame, salt: str) -> DataFrame:
    return df.withColumn("trip_id", trip_id_column(salt))


# ---------------------------------------------------------------------------
# 5. Point d'entrée : Bronze -> Silver
# ---------------------------------------------------------------------------


def to_silver(bronze: DataFrame, salt: str, period: Period) -> tuple[DataFrame, DataFrame]:
    """Bronze -> (lignes au format exact de silver.trips, lignes rejetées pour la quarantaine).

    Fonctionne sur un DataFrame batch comme streaming. Vérifie le fuseau de la
    session et le schéma de sortie (check_schema, sans comptage des nulls).
    """
    require_timezone(bronze.sparkSession)
    valid, rejected = split_valid(add_duration(standardize(bronze)), period)
    silver = (
        add_trip_id(valid, salt)
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .select(*SILVER_TRIPS.fieldNames())
    )
    return check_schema(silver, "silver.trips"), rejected


# ---------------------------------------------------------------------------
# 6. Déduplication batch sur trip_id
# ---------------------------------------------------------------------------


def deduplicate(silver: DataFrame) -> DataFrame:
    """Batch : garde une ligne par trip_id, toujours la même (relancer donne le même résultat).

    Ordre de choix : la plus ancienne `_ingestion_ts`, puis les autres colonnes du
    contrat. Les doublons restants après `montant_negatif` ne diffèrent presque
    jamais sur les colonnes de Silver (T1.1). En streaming : dropDuplicatesWithinWatermark (T1.6).
    """
    if silver.isStreaming:
        raise ValueError("deduplicate est pour le batch ; en streaming, utiliser un watermark (T1.6)")
    others = [c for c in SILVER_TRIPS.fieldNames() if c not in ("trip_id", "_ingestion_ts")]
    order = [F.col("_ingestion_ts").asc_nulls_last(), *[F.col(c).asc_nulls_last() for c in others]]
    rank = F.row_number().over(Window.partitionBy("trip_id").orderBy(*order))
    return silver.withColumn("_rank", rank).filter(F.col("_rank") == 1).drop("_rank")
