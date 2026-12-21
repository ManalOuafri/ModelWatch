"""Accès à MLflow commun aux jobs du bloc H : suivi, registre, artefacts (T1.7, T1.8).

Adresse : variable MLFLOW_TRACKING_URI (serveur de S), sinon dossier local `mlruns/` (§2.1).
Versions : `<nom>-v<n>` = version <n> du modèle <nom> du registre (§2.1) : `duration_gbt` (modèle 1,
régression de la durée) et `degradation_lr` (modèle 2, risque de dégradation).
"""

from __future__ import annotations

import os
import re
import shutil
import tempfile
from dataclasses import dataclass

from spark.common.contracts import lakehouse_root

REGISTERED_MODEL = "duration_gbt"
CLASSIFIER_MODEL = "degradation_lr"
#: Alias du registre qui désigne la version active (promouvoir = déplacer l'alias, ml/model_versions.py).
PRODUCTION_ALIAS = "production"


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
    name: str           # nom dans le registre, ex. duration_gbt
    model_version: str  # ex. duration_gbt-v1 (valeur écrite dans les tables Gold)
    number: str         # ex. 1 (version du registre)
    run_id: str


def resolve_model(mlflow, version: str | None = None, name: str = REGISTERED_MODEL) -> ModelRef:
    """`<nom>-v1`, `1` ou None -> ModelRef.

    None = la version en production (alias `production`), sinon la dernière version du registre si
    aucune n'a été promue. La dernière n'est pas forcément la bonne : un modèle fraîchement
    entraîné reste `candidate` tant qu'on ne l'a pas promu.
    """
    client = mlflow.tracking.MlflowClient()
    if version is None:
        try:
            mv = client.get_model_version_by_alias(name, PRODUCTION_ALIAS)
            return ModelRef(name, f"{name}-v{mv.version}", str(mv.version), mv.run_id)
        except Exception:  # aucun alias : aucune version promue
            pass
        versions = client.search_model_versions(f"name='{name}'")
        if not versions:
            raise RuntimeError(f"aucune version de {name} dans le registre")
        number = str(max(int(v.version) for v in versions))
    else:
        m = re.fullmatch(rf"(?:{re.escape(name)}-v)?(\d+)", version)
        if not m:
            raise ValueError(f"version invalide : {version!r} (attendu {name}-v<n> ou <n>)")
        number = m.group(1)
    mv = client.get_model_version(name, number)
    return ModelRef(name, f"{name}-v{number}", number, mv.run_id)


def has_model(mlflow, name: str) -> bool:
    """Vrai si le registre contient au moins une version de `name`."""
    return bool(mlflow.tracking.MlflowClient().search_model_versions(f"name='{name}'"))


def download(mlflow, run_id: str, artifact_path: str) -> str:
    """Télécharge un artefact du run dans un dossier temporaire et renvoie son chemin local."""
    return mlflow.artifacts.download_artifacts(run_id=run_id, artifact_path=artifact_path,
                                               dst_path=tempfile.mkdtemp(prefix="mlflow_"))


def load_spark_model(mlflow, ref: ModelRef):
    """Charge le PipelineModel d'une version du registre, lisible par tous les exécuteurs.

    Avec le serveur MLflow, le modèle est d'abord téléchargé : par défaut dans le /tmp du driver
    (spark-master), que les exécuteurs (spark-worker) ne voient pas. On le télécharge donc dans
    `dfs_tmpdir()` (lakehouse, monté sur les deux), puis on l'efface : le modèle est en mémoire.
    """
    os.makedirs(dfs_tmpdir(), exist_ok=True)
    dst = tempfile.mkdtemp(prefix="model_", dir=dfs_tmpdir())
    try:
        return mlflow.spark.load_model(f"models:/{ref.name}/{ref.number}", dfs_tmpdir=dfs_tmpdir(), dst_path=dst)
    finally:
        shutil.rmtree(dst, ignore_errors=True)


def run_metric(mlflow, run_id: str, name: str) -> float | None:
    return mlflow.tracking.MlflowClient().get_run(run_id).data.metrics.get(name)
