"""Entraînement du modèle 1 : durée du trajet (T1.7, §2.4 « Entraînement modèle 1 »).

Étapes :
  1. lit les trajets au format silver.trips (`--source`) et vérifie le schéma ;
  2. découpe dans le temps : train / validation / test (par jours entiers, sans fuite) ;
  3. apprend les agrégats de features sur le train seulement (ml/training/features.py) ;
  4. baseline = médiane de durée par paire de zones (repli zone de départ, puis global) ;
  5. GBT MLlib : petite grille, choix sur la validation, score final sur le test ;
  6. suivi MLflow (MLFLOW_TRACKING_URI, sinon dossier local mlruns/) ; si le GBT bat la
     baseline sur le test, enregistrement dans le registre `duration_gbt`
     → version `duration_gbt-v<n>` (§2.1).

Sources (`--source`) :
  - auto   (défaut) : silver.trips si la table existe, sinon l'échantillon ;
  - silver : lakehouse/silver/trips ; sample : lakehouse/sample/silver_trips ;
  - raw    : Parquet 2024 de data/raw passés par spark/common (to_silver + deduplicate).

Lancement (conteneur Spark, cf. §2.4) :
    spark-submit ml/training/train_regression.py [--source sample]
Gros volumes (Parquet bruts) : ajouter par ex. `--master local[6] --driver-memory 2500m`
avant le script et `--train-fraction 0.2` après.

Idempotence : les lectures sont sans effet de bord ; chaque lancement crée un run MLflow
(c'est son rôle) et, s'il bat la baseline, une nouvelle version du registre. Aucune table
Delta n'est écrite ici (gold.model_versions : T2.3). Code de sortie ≠ 0 en cas d'erreur.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
from datetime import date

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml.training.features import (
    BASELINE_COLUMN,
    FEATURE_COLUMNS,
    LABEL,
    PREDICTION,
    add_base_features,
    add_features,
    fit_stats,
    save_stats,
)
from spark.common.cleaning import BATCH_PERIOD, deduplicate, to_silver
from spark.common.contracts import check_schema, lakehouse_root, sample_path, table_path
from spark.common.salt import get_salt
from spark.common.session import get_spark

EXPERIMENT = "duration_regression"
REGISTERED_MODEL = "duration_gbt"
RAW_FILES = [f"data/raw/yellow_tripdata_2024-{m}.parquet" for m in ("10", "11", "12")]

#: Grille volontairement petite (temps de calcul en local) ; choix sur la MAE de validation.
GRIDS = {
    "quick": [
        {"maxDepth": 6, "maxIter": 60, "stepSize": 0.1, "lossType": "squared"},
        {"maxDepth": 8, "maxIter": 60, "stepSize": 0.1, "lossType": "squared"},
    ],
    "smoke": [{"maxDepth": 4, "maxIter": 10, "stepSize": 0.3, "lossType": "squared"}],
}


def log(msg: str) -> None:
    print(f"[train_regression] {msg}", flush=True)


# ---------------------------------------------------------------------------
# Données
# ---------------------------------------------------------------------------


def delta_exists(path: str) -> bool:
    return os.path.isdir(os.path.join(path, "_delta_log"))


def load_trips(spark: SparkSession, source: str) -> tuple[DataFrame, str]:
    if source == "auto":
        source = "silver" if delta_exists(table_path("silver.trips")) else "sample"
    if source in ("silver", "sample"):
        path = table_path("silver.trips") if source == "silver" else sample_path("silver.trips")
        if not delta_exists(path):
            raise FileNotFoundError(f"table Delta absente : {path}")
        df = spark.read.format("delta").load(path)
    elif source == "raw":
        path = ",".join(RAW_FILES)
        bronze = (
            spark.read.parquet(*RAW_FILES)
            .withColumn("_source", F.lit("batch"))
            .withColumn("_ingestion_ts", F.current_timestamp())
        )
        df, _ = to_silver(bronze, get_salt(), BATCH_PERIOD)
        df = deduplicate(df)
    else:
        raise ValueError(f"source inconnue : {source}")
    log(f"source={source} chemin={path}")
    return check_schema(df, "silver.trips"), source


def split_dates(df: DataFrame, train_end: str | None, val_end: str | None) -> tuple[date, date, date, date]:
    """Bornes (incluses) du train et de la validation, par jours entiers.

    Par défaut : 70 % des jours pour le train, 15 % pour la validation, 15 % pour le test
    (au moins un jour chacun). Ex. échantillon de 7 jours : 5 / 1 / 1 ; oct.–déc. : 64 / 14 / 14.
    """
    days = sorted(r.pickup_date for r in df.select("pickup_date").distinct().collect())
    if len(days) < 3:
        raise ValueError(f"au moins 3 jours de données nécessaires, {len(days)} trouvés")
    n_eval = max(1, round(0.15 * len(days)))
    t_end = date.fromisoformat(train_end) if train_end else days[len(days) - 2 * n_eval - 1]
    v_end = date.fromisoformat(val_end) if val_end else days[len(days) - n_eval - 1]
    if not days[0] <= t_end < v_end < days[-1]:
        raise ValueError(f"découpage invalide : train ≤ {t_end}, validation ≤ {v_end}, données {days[0]} → {days[-1]}")
    return days[0], t_end, v_end, days[-1]


# ---------------------------------------------------------------------------
# Évaluation
# ---------------------------------------------------------------------------


def metrics(df: DataFrame, pred_col: str) -> dict[str, float]:
    err = F.col(pred_col) - F.col(LABEL)
    r = df.agg(
        F.count("*").alias("n"),
        F.mean(F.abs(err)).alias("mae"),
        F.sqrt(F.mean(err * err)).alias("rmse"),
        F.percentile_approx(F.abs(err), 0.5, 1000).alias("medae"),
    ).first()
    return {"n": float(r.n), "mae": float(r.mae), "rmse": float(r.rmse), "medae": float(r.medae)}


def fmt(m: dict[str, float]) -> str:
    return f"MAE {m['mae']:.3f}  RMSE {m['rmse']:.3f}  MedAE {m['medae']:.3f}  (n={int(m['n'])})"


# ---------------------------------------------------------------------------
# MLflow
# ---------------------------------------------------------------------------


def setup_mlflow():
    # Pas d'exécutable git dans le conteneur : MLflow ne peut pas lire le SHA, inutile de l'afficher.
    os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")
    import mlflow

    uri = os.environ.get("MLFLOW_TRACKING_URI") or "file:" + os.path.abspath("mlruns")
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment(EXPERIMENT)
    log(f"MLflow : {uri} (expérience {EXPERIMENT})")
    return mlflow


def register(mlflow, model, run_id: str) -> str:
    """Enregistre le PipelineModel dans le registre ; renvoie `duration_gbt-v<n>`."""
    # Dossier temporaire partagé par le driver et les exécuteurs (repo monté dans les deux conteneurs).
    dfs_tmp = os.path.join(lakehouse_root(), "_tmp", "mlflow")
    info = mlflow.spark.log_model(model, artifact_path="model", registered_model_name=REGISTERED_MODEL,
                                  dfs_tmpdir=dfs_tmp)
    version = getattr(info, "registered_model_version", None)
    if version is None:
        client = mlflow.tracking.MlflowClient()
        version = max(int(v.version) for v in client.search_model_versions(f"run_id='{run_id}'"))
    return f"{REGISTERED_MODEL}-v{version}"


# ---------------------------------------------------------------------------
# Programme principal
# ---------------------------------------------------------------------------


def main() -> int:
    p = argparse.ArgumentParser(description="Entraînement du modèle 1 (durée du trajet)")
    p.add_argument("--source", choices=["auto", "silver", "sample", "raw"], default="auto")
    p.add_argument("--train-end", help="dernier jour du train (AAAA-MM-JJ) ; défaut : 70 %% des jours")
    p.add_argument("--val-end", help="dernier jour de la validation ; défaut : 85 %% des jours")
    p.add_argument("--train-fraction", type=float, default=1.0,
                   help="part des lignes de train données au GBT (les agrégats utilisent tout le train)")
    p.add_argument("--grid", choices=sorted(GRIDS), default="quick")
    p.add_argument("--no-register", action="store_true", help="ne pas enregistrer dans le registre MLflow")
    args = p.parse_args()
    t0 = time.time()

    spark = get_spark("train_regression")
    spark.sparkContext.setLogLevel("WARN")
    mlflow = setup_mlflow()

    trips, source = load_trips(spark, args.source)
    start, t_end, v_end, end = split_dates(trips, args.train_end, args.val_end)
    log(f"découpage : train {start} → {t_end} · validation → {v_end} · test → {end}")

    # Sur disque : toutes les lignes (11 M en --source raw) ne tiennent pas dans la mémoire du conteneur.
    trips = trips.persist(StorageLevel.DISK_ONLY)
    # Filtre d'entraînement D-05 : distance nulle exclue de l'apprentissage (pas de l'évaluation).
    in_train = (F.col("pickup_date") <= F.lit(t_end)) & (F.col("trip_distance_mi") > 0)
    stats = fit_stats(add_base_features(trips.filter(in_train)))

    featured = add_features(trips, stats)
    train = featured.filter(in_train)
    if args.train_fraction < 1.0:
        train = train.sample(fraction=args.train_fraction, seed=42)
    train = train.cache()
    val = featured.filter((F.col("pickup_date") > F.lit(t_end)) & (F.col("pickup_date") <= F.lit(v_end))).cache()
    test = featured.filter(F.col("pickup_date") > F.lit(v_end)).cache()
    log(f"lignes : train {train.count()} · validation {val.count()} · test {test.count()}")
    trips.unpersist()  # train, validation et test sont matérialisés : on libère le disque

    with mlflow.start_run(run_name=f"gbt-{source}") as run:
        mlflow.set_tags({"task": "T1.7", "model_type": "regression", "source": source})
        mlflow.log_params({
            "source": source, "train_start": str(start), "train_end": str(t_end), "val_end": str(v_end),
            "test_end": str(end), "train_fraction": args.train_fraction, "grid": args.grid,
            "features": ",".join(FEATURE_COLUMNS), "train_filter": "trip_distance_mi > 0",
        })

        base_val, base_test = metrics(val, BASELINE_COLUMN), metrics(test, BASELINE_COLUMN)
        log(f"baseline (médiane par paire) · validation {fmt(base_val)}")
        log(f"baseline (médiane par paire) · test       {fmt(base_test)}")
        mlflow.log_metrics({"baseline_mae_val": base_val["mae"], "baseline_mae_test": base_test["mae"],
                            "baseline_rmse_test": base_test["rmse"]})

        assembler = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features")
        best = None
        for i, params in enumerate(GRIDS[args.grid]):
            gbt = GBTRegressor(featuresCol="features", labelCol=LABEL, predictionCol=PREDICTION,
                               subsamplingRate=0.8, seed=42, maxBins=64, **params)
            t = time.time()
            model = Pipeline(stages=[assembler, gbt]).fit(train)
            m_val = metrics(model.transform(val), PREDICTION)
            log(f"GBT {params} · validation {fmt(m_val)} · {time.time() - t:.0f} s")
            mlflow.log_metrics({f"grid{i}_mae_val": m_val["mae"], f"grid{i}_rmse_val": m_val["rmse"]})
            if best is None or m_val["mae"] < best[2]["mae"]:
                best = (params, model, m_val)

        params, model, m_val = best
        m_test = metrics(model.transform(test), PREDICTION)
        gain = (base_test["mae"] - m_test["mae"]) / base_test["mae"] * 100
        log(f"retenu {params}")
        log(f"GBT · test {fmt(m_test)} · gain sur la baseline : {gain:.1f} %")
        mlflow.log_params({f"best_{k}": v for k, v in params.items()})
        mlflow.log_metrics({"mae_val": m_val["mae"], "rmse_val": m_val["rmse"], "mae_test": m_test["mae"],
                            "rmse_test": m_test["rmse"], "medae_test": m_test["medae"],
                            "gain_vs_baseline_pct": gain, "n_train": train.count(), "n_test": m_test["n"]})

        importances = model.stages[-1].featureImportances.toArray().tolist()
        ranked = sorted(zip(FEATURE_COLUMNS, importances), key=lambda x: -x[1])
        log("importance des features : " + ", ".join(f"{n} {v:.3f}" for n, v in ranked))

        with tempfile.TemporaryDirectory() as tmp:
            save_stats(stats, os.path.join(tmp, "feature_stats"))
            with open(os.path.join(tmp, "feature_importances.json"), "w", encoding="utf-8") as f:
                json.dump(dict(ranked), f, indent=2)
            mlflow.log_artifacts(os.path.join(tmp, "feature_stats"), "feature_stats")
            mlflow.log_artifact(os.path.join(tmp, "feature_importances.json"))

        beats = m_test["mae"] < base_test["mae"]
        mlflow.set_tag("beats_baseline", str(beats).lower())
        if not beats:
            log("ATTENTION : le GBT ne bat pas la baseline sur le test ; modèle non enregistré")
        elif args.no_register:
            log("--no-register : modèle non enregistré dans le registre")
        else:
            version = register(mlflow, model, run.info.run_id)
            mlflow.set_tag("model_version", version)
            log(f"modèle enregistré : {version} (run {run.info.run_id})")

    log(f"terminé en {time.time() - t0:.0f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
