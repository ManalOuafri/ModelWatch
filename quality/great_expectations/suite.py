"""Suite Great Expectations de l'entrée de Silver (T1.5).

Une ou plusieurs expectations par règle de `validation_rules` (spark/common/cleaning.py),
avec les mêmes seuils (importés, jamais recopiés) et le nom de la règle dans `meta.regle`.
Le rapport (Data Docs) affiche ainsi, règle par règle, le nombre de lignes en défaut.

Deux usages (quality/run_checks.py) :
  - couche `bronze` : données qui entrent dans Silver ; informatif, les rejets vont en quarantaine ;
  - couche `silver` : table silver.trips ; bloquant, 100 % des lignes doivent passer.

Différence avec `split_valid` : une ligne peut faire échouer plusieurs expectations (GE compte
chaque règle à part), alors que la quarantaine ne garde que la première règle non respectée.

Le contexte GX (configuration, résultats, Data Docs) est écrit dans lakehouse/quality/, hors Git :
les Data Docs contiennent des exemples de valeurs. Seul ce code est versionné.
"""

from __future__ import annotations

import os

# Pas d'envoi de statistiques d'usage aux serveurs de GX (RGPD, données hors du projet).
os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")

from dataclasses import dataclass
from typing import Literal

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.common.cleaning import (
    DURATION_MAX_MINUTES,
    DURATION_MIN_MINUTES,
    IDLE_MAX_MPH,
    IDLE_MIN_MINUTES,
    REQUIRED_COLUMNS,
    SPEED_MAX_MPH,
    Period,
    add_duration,
    speed_mph,
    standardize,
)
from spark.common.contracts import SOURCES, ZONE_MAX, ZONE_MIN, lakehouse_root

Layer = Literal["bronze", "silver"]

#: Expectation propre à silver.trips (pas une règle de nettoyage : résultat de la déduplication).
SILVER_ONLY_RULE = "trip_id_unique"


@dataclass(frozen=True)
class Check:
    rule: str
    expectation: gxe.Expectation


def gx_root() -> str:
    return f"{lakehouse_root()}/quality"


# ---------------------------------------------------------------------------
# Préparation : colonnes vérifiées
# ---------------------------------------------------------------------------


def prepare(df: DataFrame, layer: Layer) -> DataFrame:
    """Ajoute les colonnes calculées sur lesquelles portent les expectations.

    bronze : colonnes du contrat (standardize) + duration_min + pickup_date + speed_mph ;
    silver : silver.trips (qui a déjà pickup_date) + speed_mph.
    """
    if layer == "bronze":
        df = add_duration(standardize(df)).withColumn("pickup_date", F.to_date("pickup_ts"))
    return df.withColumn("speed_mph", speed_mph())


# ---------------------------------------------------------------------------
# Expectations, règle par règle
# ---------------------------------------------------------------------------


def _between(rule: str, column: str, description: str, **kwargs) -> Check:
    return Check(rule, gxe.ExpectColumnValuesToBeBetween(
        column=column, description=description, meta={"regle": rule}, **kwargs))


def build_checks(period: Period, columns: list[str], layer: Layer) -> list[Check]:
    """Expectations des règles de nettoyage, limitées aux colonnes présentes.

    `total_amount` n'existe qu'à l'entrée (bronze) : la règle montant_negatif n'est pas
    vérifiable sur silver.trips, qui ne garde pas les montants.
    """
    checks = [
        *[
            Check("colonne_obligatoire_nulle", gxe.ExpectColumnValuesToNotBeNull(
                column=c, description=f"{c} jamais nulle", meta={"regle": "colonne_obligatoire_nulle"}))
            for c in REQUIRED_COLUMNS
        ],
        Check("source_inconnue", gxe.ExpectColumnValuesToBeInSet(
            column="_source", value_set=list(SOURCES), description=f"_source dans {list(SOURCES)}",
            meta={"regle": "source_inconnue"})),
        _between("montant_negatif", "total_amount", "montant total ≥ 0 (sinon annulation)", min_value=0),
        _between("zone_hors_1_265", "pu_zone_id", f"zone de départ entre {ZONE_MIN} et {ZONE_MAX}",
                 min_value=ZONE_MIN, max_value=ZONE_MAX),
        _between("zone_hors_1_265", "do_zone_id", f"zone d'arrivée entre {ZONE_MIN} et {ZONE_MAX}",
                 min_value=ZONE_MIN, max_value=ZONE_MAX),
        # Sur la date (comme la règle Spark) et pas sur l'horodatage : GE lirait une borne
        # datetime comme de l'UTC, soit 5 h de décalage avec la session (heure de New York).
        _between("date_hors_periode", "pickup_date", f"date de départ entre le {period[0]} et le {period[1]}",
                 min_value=period[0], max_value=period[1]),
        Check("depart_apres_arrivee", gxe.ExpectColumnPairValuesAToBeGreaterThanB(
            column_A="dropoff_ts", column_B="pickup_ts", or_equal=False,
            ignore_row_if="either_value_is_missing",  # les nulls relèvent de colonne_obligatoire_nulle
            description="arrivée strictement après le départ", meta={"regle": "depart_apres_arrivee"})),
        _between("distance_negative", "trip_distance_mi", "distance ≥ 0 mi", min_value=0),
        _between("duree_hors_1_180", "duration_min",
                 f"durée entre {DURATION_MIN_MINUTES:g} et {DURATION_MAX_MINUTES:g} min",
                 min_value=DURATION_MIN_MINUTES, max_value=DURATION_MAX_MINUTES),
        _between("vitesse_aberrante", "speed_mph", f"vitesse moyenne ≤ {SPEED_MAX_MPH:g} mph",
                 max_value=SPEED_MAX_MPH),
        _between("trajet_immobile", "speed_mph",
                 f"trajet de plus de {IDLE_MIN_MINUTES:g} min : vitesse ≥ {IDLE_MAX_MPH:g} mph",
                 min_value=IDLE_MAX_MPH, row_condition=f"duration_min > {IDLE_MIN_MINUTES}",
                 condition_parser="spark"),
    ]
    if layer == "silver":
        checks.append(Check(SILVER_ONLY_RULE, gxe.ExpectColumnValuesToBeUnique(
            column="trip_id", description="un seul trajet par trip_id (déduplication)",
            meta={"regle": SILVER_ONLY_RULE})))
    return [c for c in checks if all(col in columns for col in _columns_of(c.expectation))]


def _columns_of(expectation: gxe.Expectation) -> list[str]:
    if isinstance(expectation, gxe.ExpectColumnPairValuesAToBeGreaterThanB):
        return [expectation.column_A, expectation.column_B]
    return [expectation.column]


# ---------------------------------------------------------------------------
# Exécution
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CheckResult:
    rule: str
    description: str
    success: bool
    unexpected: int
    checked: int


def run_suite(
    df: DataFrame,
    layer: Layer,
    period: Period,
    name: str,
    data_docs: bool = True,
) -> tuple[bool, list[CheckResult]]:
    """Valide `df` (déjà passé par `prepare`) et met à jour les Data Docs.

    data_docs=False : contexte en mémoire, sans fichiers (tests unitaires).
    """
    context = (
        gx.get_context(mode="file", project_root_dir=gx_root())
        if data_docs
        else gx.get_context(mode="ephemeral")
    )
    checks = build_checks(period, df.columns, layer)
    suite = gx.ExpectationSuite(name=f"silver_entree_{layer}", expectations=[c.expectation for c in checks])
    suite = context.suites.add_or_update(suite)
    asset_name = f"{layer}_trips"
    datasource = context.data_sources.add_or_update_spark("modelwatch_spark")
    asset = next((a for a in datasource.assets if a.name == asset_name), None) \
        or datasource.add_dataframe_asset(asset_name)
    batch = next((b for b in asset.batch_definitions if b.name == "tout"), None) \
        or asset.add_batch_definition_whole_dataframe("tout")
    definition = context.validation_definitions.add_or_update(
        gx.ValidationDefinition(name=name, data=batch, suite=suite))
    actions = [gx.checkpoint.UpdateDataDocsAction(name="data_docs")] if data_docs else []
    checkpoint = context.checkpoints.add_or_update(
        gx.Checkpoint(name=name, validation_definitions=[definition], actions=actions, result_format="SUMMARY"))

    run = checkpoint.run(batch_parameters={"dataframe": df})
    results = []
    for validation in run.run_results.values():
        for r in validation.results:
            config = r.expectation_config
            results.append(CheckResult(
                rule=config.meta["regle"],
                description=config.description,
                success=r.success,
                unexpected=int(r.result.get("unexpected_count") or 0),
                checked=int(r.result.get("element_count") or 0),
            ))
    return run.success, results


def data_docs_index() -> str:
    """Chemin de la page d'accueil des Data Docs (dans le conteneur ou sur la machine)."""
    return f"{gx_root()}/gx/uncommitted/data_docs/local_site/index.html"

