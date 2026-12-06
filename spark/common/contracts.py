"""Contrat entre les blocs ModelWatch (§2 de tasks.md).

Source unique de vérité pour les schémas des tables partagées entre les blocs
M (Données), H (ML et monitoring) et S (Plateforme et restitution).

Règles :
- tout job qui lit ou écrit une table du contrat importe son schéma d'ici et
  appelle `check_schema` sur son entrée ou sa sortie ;
- on ne modifie jamais ce fichier en silence : PR relue par les consommatrices
  de la table + une ligne dans le Journal de tasks.md.

Utilisation :
    from spark.common.contracts import check_schema, table_path

    df = check_schema(spark.read.format("delta").load(table_path("silver.trips")),
                      "silver.trips")
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# 1. Conventions communes (§2.1)
# ---------------------------------------------------------------------------

#: Valeur de `spark.sql.session.timeZone` pour tous les jobs.
TIMEZONE = "America/New_York"

#: Identifiants de zones TLC valides, et code « toutes zones » des agrégats.
ZONE_MIN = 1
ZONE_MAX = 265
ALL_ZONES = 0

#: trip_id = sha256(concat_ws(TRIP_ID_SEPARATOR, sel, coalesce(vendor_id, ""),
#:     pickup_ts, dropoff_ts, pu_zone_id, do_zone_id)) en hexadécimal, timestamps
#:     formatés avec TRIP_ID_TS_FORMAT. Calculé uniquement par spark/common.
TRIP_ID_SEPARATOR = "|"
TRIP_ID_TS_FORMAT = "yyyy-MM-dd HH:mm:ss"

#: Valeurs autorisées de la colonne technique `_source`.
SOURCES = ("batch", "stream")

#: Valeurs autorisées dans `gold.model_versions`.
MODEL_TYPES = ("regression", "classification")
MODEL_STATUSES = ("candidate", "production", "retired")


# ---------------------------------------------------------------------------
# 2. Schémas des tables (§2.2 et §2.3)
#    StructField(nom, type, nullable) : nullable=False <=> « Null ? non ».
#    `timestamp` du contrat = TimestampType (et non TimestampNTZType).
# ---------------------------------------------------------------------------

SILVER_TRIPS = StructType(
    [
        StructField("trip_id", StringType(), False),
        StructField("vendor_id", IntegerType(), True),
        StructField("pickup_ts", TimestampType(), False),
        StructField("dropoff_ts", TimestampType(), False),
        StructField("pickup_date", DateType(), False),
        StructField("pu_zone_id", IntegerType(), False),
        StructField("do_zone_id", IntegerType(), False),
        StructField("passenger_count", IntegerType(), True),
        StructField("trip_distance_mi", DoubleType(), False),
        StructField("duration_min", DoubleType(), False),
        StructField("_source", StringType(), False),
        StructField("_ingestion_ts", TimestampType(), False),
    ]
)

# Même schéma que silver.trips (copie, pour qu'une modification de l'un
# ne modifie pas l'autre par accident).
GOLD_TRIPS = StructType(list(SILVER_TRIPS.fields))

# Textes nullables : le référentiel TLC contient « Unknown » / « N/A » (zones 264-265).
DIM_ZONES = StructType(
    [
        StructField("zone_id", IntegerType(), False),
        StructField("borough", StringType(), True),
        StructField("zone", StringType(), True),
        StructField("service_zone", StringType(), True),
    ]
)

GOLD_PREDICTIONS = StructType(
    [
        StructField("trip_id", StringType(), False),
        StructField("model_version", StringType(), False),
        StructField("pickup_ts", TimestampType(), False),
        StructField("pu_zone_id", IntegerType(), False),
        StructField("do_zone_id", IntegerType(), False),
        StructField("predicted_min", DoubleType(), False),
        StructField("actual_min", DoubleType(), True),
        StructField("abs_error_min", DoubleType(), True),
        StructField("scored_ts", TimestampType(), False),
    ]
)

GOLD_MONITORING_HOURLY = StructType(
    [
        StructField("window_start", TimestampType(), False),
        StructField("pu_zone_id", IntegerType(), False),
        StructField("model_version", StringType(), False),
        StructField("n_trips", LongType(), False),
        StructField("n_with_actual", LongType(), False),
        StructField("coverage", DoubleType(), False),
        StructField("mae", DoubleType(), True),
        StructField("rmse", DoubleType(), True),
        StructField("psi", DoubleType(), True),
        StructField("risk_score", DoubleType(), True),
        StructField("alert", BooleanType(), False),  # false si mae est null
    ]
)

# Métriques nullables (null selon le type de modèle), le reste obligatoire.
GOLD_MODEL_VERSIONS = StructType(
    [
        StructField("model_version", StringType(), False),
        StructField("model_type", StringType(), False),
        StructField("trained_at", TimestampType(), False),
        StructField("train_period", StringType(), False),
        StructField("mae_test", DoubleType(), True),
        StructField("rmse_test", DoubleType(), True),
        StructField("f1_test", DoubleType(), True),
        StructField("pr_auc_test", DoubleType(), True),
        StructField("status", StringType(), False),
    ]
)


# ---------------------------------------------------------------------------
# 3. Registre des tables
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TableContract:
    """Une table du contrat : son schéma, son emplacement et sa productrice."""

    name: str  # nom logique, ex. "silver.trips"
    layer: str  # couche, 1er niveau du chemin Delta
    table: str  # table, 2e niveau du chemin Delta
    schema: StructType
    producer: str  # bloc producteur : "M", "H" ou "S"
    partition_by: tuple[str, ...] = ()


TABLES: dict[str, TableContract] = {
    c.name: c
    for c in (
        TableContract("silver.trips", "silver", "trips", SILVER_TRIPS, "M", ("pickup_date",)),
        TableContract("gold.trips", "gold", "trips", GOLD_TRIPS, "M", ("pickup_date",)),
        TableContract("dim.zones", "dim", "zones", DIM_ZONES, "M"),
        TableContract("gold.predictions", "gold", "predictions", GOLD_PREDICTIONS, "H"),
        TableContract(
            "gold.monitoring_hourly", "gold", "monitoring_hourly", GOLD_MONITORING_HOURLY, "H"
        ),
        TableContract("gold.model_versions", "gold", "model_versions", GOLD_MODEL_VERSIONS, "H"),
    )
}


def get_contract(table_name: str) -> TableContract:
    """Renvoie le contrat d'une table, ou lève ValueError si elle n'existe pas."""
    try:
        return TABLES[table_name]
    except KeyError:
        raise ValueError(
            f"Table inconnue du contrat : {table_name!r}. "
            f"Tables connues : {', '.join(sorted(TABLES))}"
        ) from None


# ---------------------------------------------------------------------------
# 4. Chemins Delta (§2.1) : lakehouse/<couche>/<table>, lakehouse/sample/<table>
# ---------------------------------------------------------------------------


def lakehouse_root() -> str:
    """Racine du lakehouse : variable d'environnement LAKEHOUSE_ROOT, sinon `lakehouse`.

    Lue à chaque appel (pas à l'import), pour qu'un job ou un test puisse la changer.
    """
    return os.environ.get("LAKEHOUSE_ROOT", "lakehouse").rstrip("/\\")


def table_path(table_name: str) -> str:
    """Chemin Delta d'une table, ex. `table_path("silver.trips")` -> `lakehouse/silver/trips`."""
    c = get_contract(table_name)
    return f"{lakehouse_root()}/{c.layer}/{c.table}"


def sample_path(table_name: str) -> str:
    """Chemin de l'échantillon d'une table, ex. `sample_path("silver.trips")` -> `lakehouse/sample/silver_trips`."""
    c = get_contract(table_name)
    return f"{lakehouse_root()}/sample/{c.layer}_{c.table}"


# ---------------------------------------------------------------------------
# 5. Contrôle de schéma
# ---------------------------------------------------------------------------


class ContractError(ValueError):
    """Un DataFrame ne respecte pas le contrat d'une table."""

    def __init__(self, table_name: str, problems: list[str]):
        self.table_name = table_name
        self.problems = list(problems)
        lines = "\n".join(f"  - {p}" for p in self.problems)
        super().__init__(f"Schéma non conforme au contrat '{table_name}' :\n{lines}")


def compare_schemas(actual: StructType, table_name: str) -> list[str]:
    """Compare un schéma au contrat et renvoie la liste des écarts (vide si conforme).

    Vérifie les noms (manquants, en trop, en double) et les types.
    Ignore l'ordre des colonnes (Delta lit et écrit par nom) et le drapeau
    `nullable` (Spark marque `nullable=True` la plupart des colonnes calculées
    ou lues depuis Parquet, même sans valeur nulle) : voir `check_nulls` de
    `check_schema` pour contrôler les valeurs.
    """
    expected = get_contract(table_name).schema
    problems: list[str] = []

    actual_names = [f.name for f in actual.fields]
    duplicated = sorted({n for n in actual_names if actual_names.count(n) > 1})
    if duplicated:
        problems.append(f"colonnes en double : {', '.join(duplicated)}")

    actual_by_name = {f.name: f for f in actual.fields}
    expected_names = set(expected.fieldNames())

    missing = [f.name for f in expected.fields if f.name not in actual_by_name]
    if missing:
        problems.append(f"colonnes manquantes : {', '.join(missing)}")

    extra = [n for n in dict.fromkeys(actual_names) if n not in expected_names]
    if extra:
        problems.append(f"colonnes en trop : {', '.join(extra)}")

    wrong_type = [
        f"{f.name} (attendu {f.dataType.simpleString()}, "
        f"reçu {actual_by_name[f.name].dataType.simpleString()})"
        for f in expected.fields
        if f.name in actual_by_name and actual_by_name[f.name].dataType != f.dataType
    ]
    if wrong_type:
        problems.append(f"mauvais type : {', '.join(wrong_type)}")

    return problems


def check_schema(df: DataFrame, table_name: str, check_nulls: bool = False) -> DataFrame:
    """Vérifie qu'un DataFrame respecte le contrat de `table_name`, sinon lève ContractError.

    - noms et types : toujours vérifiés (gratuit, ne lance aucun job Spark) ;
    - `check_nulls=True` : compte en plus les valeurs nulles dans les colonnes
      déclarées non nulles. Lance un job Spark (un passage sur les données) ;
      impossible sur un DataFrame streaming. À activer avant d'écrire une table.

    Renvoie le DataFrame pour pouvoir chaîner : `df = check_schema(df, "silver.trips")`.
    """
    problems = compare_schemas(df.schema, table_name)

    # Le comptage des nulls n'a de sens que si les colonnes existent et sont bien typées.
    if check_nulls and not problems:
        if df.isStreaming:
            raise ValueError("check_nulls=True est impossible sur un DataFrame streaming")
        required = [f.name for f in get_contract(table_name).schema.fields if not f.nullable]
        counts = df.select(
            [F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in required]
        ).first()
        with_nulls = [f"{c} ({counts[c]})" for c in required if counts[c]]
        if with_nulls:
            problems.append(f"valeurs nulles dans des colonnes non nulles : {', '.join(with_nulls)}")

    if problems:
        raise ContractError(table_name, problems)
    return df
