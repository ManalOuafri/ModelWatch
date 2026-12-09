"""gold.model_versions : une ligne par version des modèles 1 et 2, tirée du registre MLflow (T2.3, T2.5).

Colonnes (§2.3) : model_version (`<nom>-v<n>`), model_type, trained_at (début du run),
train_period (`début/fin` du train), métriques de test (MAE/RMSE pour la régression,
F1/PR-AUC pour la classification, null sinon) et status :
  - production : la version qui porte l'alias `production` dans le registre ;
  - retired    : une version plus ancienne que celle en production ;
  - candidate  : les autres (plus récentes que la production, ou aucune version promue).
Promouvoir une version (décision « promouvoir une version », §0) = déplacer l'alias :
    spark-submit ml/model_versions.py --promote duration_gbt-v2 [--source sample]

La table est réécrite depuis le registre par MERGE sur model_version (idempotent) à chaque
entraînement, à chaque monitoring, et par ce script lancé seul. Code de sortie ≠ 0 en cas d'erreur.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from ml.data import log, merge_into, output_path, resolve_source, verify_table
from ml.registry import CLASSIFIER_MODEL, REGISTERED_MODEL, resolve_model, setup_mlflow
from spark.common.contracts import GOLD_MODEL_VERSIONS
from spark.common.session import get_spark

TABLE = "gold.model_versions"
PRODUCTION_ALIAS = "production"
MODEL_TYPES = {REGISTERED_MODEL: "regression", CLASSIFIER_MODEL: "classification"}
METRICS = {"regression": ("mae_test", "rmse_test"), "classification": ("f1_test", "pr_auc_test")}


def registry_rows(mlflow) -> list[dict]:
    """Lignes de gold.model_versions pour toutes les versions des deux modèles du registre."""
    client = mlflow.tracking.MlflowClient()
    rows = []
    for name, model_type in MODEL_TYPES.items():
        versions = client.search_model_versions(f"name='{name}'")
        if not versions:
            continue
        try:
            prod = int(client.get_model_version_by_alias(name, PRODUCTION_ALIAS).version)
        except Exception:  # aucun alias : aucune version promue
            prod = None
        for v in versions:
            n = int(v.version)
            run = client.get_run(v.run_id)
            params, metrics = run.data.params, run.data.metrics
            status = "candidate" if prod is None or n > prod else ("production" if n == prod else "retired")
            row = {
                "model_version": f"{name}-v{n}",
                "model_type": model_type,
                "trained_at": datetime.fromtimestamp(run.info.start_time / 1000, tz=timezone.utc),
                "train_period": f"{params.get('train_start', '?')}/{params.get('train_end', '?')}",
                "mae_test": None, "rmse_test": None, "f1_test": None, "pr_auc_test": None,
                "status": status,
            }
            for m in METRICS[model_type]:
                row[m] = metrics.get(m)
            rows.append(row)
    return sorted(rows, key=lambda r: r["model_version"])


def sync_model_versions(spark: SparkSession, mlflow, source: str) -> int:
    """Réécrit gold.model_versions (chemin selon la source) depuis le registre. Renvoie le nombre de lignes."""
    rows = registry_rows(mlflow)
    path = output_path(TABLE, source)
    if not rows:
        log("model_versions", "registre vide : rien à écrire")
        return 0
    df = spark.createDataFrame(rows, schema=GOLD_MODEL_VERSIONS)
    merge_into(spark, df, TABLE, path, keys=["model_version"])
    n = verify_table(spark, TABLE, path, keys=["model_version"])
    summary = ", ".join(f"{r['model_version']} ({r['status']})" for r in rows)
    log("model_versions", f"{path} : {n} versions · {summary}")
    return n


def promote(mlflow, version: str) -> str:
    """Pose l'alias `production` sur une version (`duration_gbt-v2`, `degradation_lr-v1`, ...)."""
    name = next((n for n in MODEL_TYPES if version.startswith(f"{n}-v")), None)
    if name is None:
        raise ValueError(f"version inconnue : {version!r} (attendu {' ou '.join(f'{n}-v<n>' for n in MODEL_TYPES)})")
    ref = resolve_model(mlflow, version, name)
    mlflow.tracking.MlflowClient().set_registered_model_alias(name, PRODUCTION_ALIAS, ref.number)
    return ref.model_version


def main() -> int:
    p = argparse.ArgumentParser(description="Met à jour gold.model_versions depuis le registre MLflow")
    p.add_argument("--source", choices=["auto", "silver", "sample", "raw_all"], default="auto",
                   help="emplacement de la table (auto : réel si silver.trips existe, sinon échantillon)")
    p.add_argument("--promote", action="append", default=[], metavar="VERSION",
                   help="met cette version en production avant la mise à jour (répétable)")
    args = p.parse_args()

    spark = get_spark("model_versions")
    spark.sparkContext.setLogLevel("WARN")
    mlflow = setup_mlflow()
    for v in args.promote:
        log("model_versions", f"{promote(mlflow, v)} passe en production")
    sync_model_versions(spark, mlflow, resolve_source(args.source))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
