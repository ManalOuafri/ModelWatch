"""Prédiction du modèle 1 au format gold.predictions, commune au batch et au streaming (T1.8, T2.4).

Un seul code pour les deux chemins : les features sont recalculées avec les agrégats sauvegardés
à l'entraînement (artefact `feature_stats/` du run), la prédiction est bornée à [1, 180] min
(l'intervalle des durées valides de Silver), et la durée réelle de Silver donne l'erreur.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.registry import ModelRef, download, load_spark_model
from ml.training.features import LABEL, PREDICTION, FeatureStats, add_features, load_stats

TABLE = "gold.predictions"
KEYS = ["trip_id", "model_version"]
MIN_PREDICTION, MAX_PREDICTION = 1.0, 180.0


@dataclass(frozen=True)
class Scorer:
    ref: ModelRef
    model: PipelineModel
    stats: FeatureStats


def load_scorer(spark, mlflow, ref: ModelRef) -> Scorer:
    """Charge le modèle et ses agrégats de features depuis le registre MLflow."""
    stats = load_stats(spark, download(mlflow, ref.run_id, "feature_stats"))
    return Scorer(ref, load_spark_model(mlflow, ref), stats)


def predict(trips: DataFrame, scorer: Scorer) -> DataFrame:
    """Trajets au format silver.trips -> lignes de gold.predictions (colonnes et ordre du contrat)."""
    predicted = F.least(F.greatest(F.col(PREDICTION), F.lit(MIN_PREDICTION)), F.lit(MAX_PREDICTION))
    return scorer.model.transform(add_features(trips, scorer.stats)).select(
        "trip_id",
        F.lit(scorer.ref.model_version).alias("model_version"),
        "pickup_ts",
        "pu_zone_id",
        "do_zone_id",
        predicted.alias("predicted_min"),
        F.col(LABEL).alias("actual_min"),
        F.abs(predicted - F.col(LABEL)).alias("abs_error_min"),
        F.current_timestamp().alias("scored_ts"),
    )
