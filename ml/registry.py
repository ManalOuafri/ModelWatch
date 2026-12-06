"""Accès à MLflow commun aux jobs du bloc H : suivi, registre, artefacts (T1.7, T1.8).

Adresse : variable MLFLOW_TRACKING_URI (serveur de S), sinon dossier local `mlruns/` (§2.1).
Versions : `duration_gbt-v<n>` = version <n> du modèle `duration_gbt` du registre (§2.1).
"""

from __future__ import annotations

import os
import re
import tempfile
from dataclasses import dataclass

from spark.common.contracts import lakehouse_root

REGISTERED_MODEL = "duration_gbt"


def setup_mlflow(experiment: str | None = None):
    # Pas d'exécutable git dans le conteneur : MLflow ne peut pas lire le SHA, inutile de l'afficher.
    os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")
    import mlflow

    uri = os.environ.get("MLFLOW_TRACKING_URI") or "file:" + os.path.abspath("mlruns")
    mlflow.set_tracking_uri(uri)
    if experiment:
        mlflow.set_experiment(experiment)
    return mlflow


def dfs_tmpdir() -> str:
    """Dossier temporaire de mlflow.spark, partagé par le driver et les exécuteurs (repo monté partout)."""
    return os.path.join(lakehouse_root(), "_tmp", "mlflow")


@dataclass(frozen=True)
class ModelRef:
    model_version: str  # ex. duration_gbt-v1 (valeur écrite dans les tables Gold)
    number: str         # ex. 1 (version du registre)
    run_id: str


def resolve_model(mlflow, version: str | None = None) -> ModelRef:
    """`duration_gbt-v1`, `1` ou None (dernière version du registre) -> ModelRef."""
    client = mlflow.tracking.MlflowClient()
    if version is None:
        versions = client.search_model_versions(f"name='{REGISTERED_MODEL}'")
        if not versions:
            raise RuntimeError(f"aucune version de {REGISTERED_MODEL} dans le registre : lancer train_regression.py")
        number = str(max(int(v.version) for v in versions))
    else:
        m = re.fullmatch(rf"(?:{REGISTERED_MODEL}-v)?(\d+)", version)
        if not m:
            raise ValueError(f"version invalide : {version!r} (attendu {REGISTERED_MODEL}-v<n> ou <n>)")
        number = m.group(1)
    mv = client.get_model_version(REGISTERED_MODEL, number)
    return ModelRef(f"{REGISTERED_MODEL}-v{number}", number, mv.run_id)


def download(mlflow, run_id: str, artifact_path: str) -> str:
    """Télécharge un artefact du run dans un dossier temporaire et renvoie son chemin local."""
    return mlflow.artifacts.download_artifacts(run_id=run_id, artifact_path=artifact_path,
                                               dst_path=tempfile.mkdtemp(prefix="mlflow_"))


def load_spark_model(mlflow, ref: ModelRef):
    return mlflow.spark.load_model(f"models:/{REGISTERED_MODEL}/{ref.number}", dfs_tmpdir=dfs_tmpdir())


def run_metric(mlflow, run_id: str, name: str) -> float | None:
    return mlflow.tracking.MlflowClient().get_run(run_id).data.metrics.get(name)
