"""Copie le registre MLflow local (mlruns/) vers le serveur MLflow de S (T2.3, §2.1).

Jusqu'au 14/12, les modèles du bloc H étaient suivis dans le dossier local `mlruns/` (§2.1 :
« en attendant le serveur de S »). Les services de la plateforme (score-stream, DAG Airflow)
lisent le serveur `http://mlflow:5000`. Ce script y recopie, pour chaque version enregistrée :
  - le run (nom, date de début et de fin, paramètres, dernières valeurs des métriques, tags) ;
  - tous ses artefacts (modèle Spark, feature_stats/, psi_reference/, importances...) ;
  - la version du registre, **avec le même numéro** (duration_gbt-v1 reste duration_gbt-v1 :
    c'est la valeur écrite dans les tables Gold), et les alias (`production`).
Les runs non enregistrés (essais, runs interrompus) restent dans mlruns/.

Idempotent : un run déjà copié est reconnu par son tag `source_run_id` (une copie interrompue,
sans le tag `migration_complete`, est supprimée et refaite) ; une version déjà
présente est vérifiée (même run d'origine) puis ignorée. Arrêt avec un code ≠ 0 si le serveur
a déjà une autre version sous le même numéro (les numéros ne peuvent pas être choisis).

Sans Spark : se lance avec python dans le conteneur Spark (les chemins de mlruns/ y sont valides) :
    docker compose -f docker/compose.core.yml exec -T -w /opt/modelwatch -e PYTHONPATH=/opt/modelwatch \\
        spark-master python3 ml/migrate_registry.py --target http://mlflow:5000
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile

os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")

import mlflow  # noqa: E402
from mlflow.entities import Metric, Param  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

MODELS = ("duration_gbt", "degradation_lr")  # ml/registry.py : REGISTERED_MODEL, CLASSIFIER_MODEL
SOURCE_TAG = "source_run_id"
COMPLETE_TAG = "migration_complete"


def log(msg: str) -> None:
    print(f"[migrate_registry] {msg}", flush=True)


def copy_run(src: MlflowClient, dst: MlflowClient, run_id: str) -> str:
    """Copie un run (et ses artefacts) ; renvoie l'identifiant du run sur la cible."""
    run = src.get_run(run_id)
    exp_name = src.get_experiment(run.info.experiment_id).name
    exp = dst.get_experiment_by_name(exp_name)
    exp_id = exp.experiment_id if exp else dst.create_experiment(exp_name)
    for old in dst.search_runs([exp_id], filter_string=f"tags.{SOURCE_TAG} = '{run_id}'"):
        if old.data.tags.get(COMPLETE_TAG) == "true":
            log(f"run {run_id} déjà copié → {old.info.run_id}")
            return old.info.run_id
        dst.delete_run(old.info.run_id)  # copie interrompue : on recommence
        log(f"copie incomplète {old.info.run_id} supprimée")

    tags = {k: v for k, v in run.data.tags.items() if not k.startswith("mlflow.") or k == "mlflow.runName"}
    tags[SOURCE_TAG] = run_id
    new = dst.create_run(exp_id, start_time=run.info.start_time, tags=tags, run_name=run.info.run_name)
    new_id = new.info.run_id
    metrics = [Metric(k, v, run.info.end_time or run.info.start_time, 0) for k, v in run.data.metrics.items()]
    params = [Param(k, v) for k, v in run.data.params.items()]
    for i in range(0, max(len(metrics), len(params), 1), 100):  # log_batch : 100 paramètres au plus
        dst.log_batch(new_id, metrics=metrics[i:i + 100], params=params[i:i + 100])
    with tempfile.TemporaryDirectory() as tmp:
        local = src.download_artifacts(run_id, "", tmp)
        dst.log_artifacts(new_id, local)
    dst.set_terminated(new_id, run.info.status, end_time=run.info.end_time)
    dst.set_tag(new_id, "mlflow.runName", run.info.run_name)
    dst.set_tag(new_id, COMPLETE_TAG, "true")  # posé en dernier : la copie est complète
    log(f"run {run_id} ({exp_name}/{run.info.run_name}) copié → {new_id}")
    return new_id


def artifact_subpath(source: str, run_id: str) -> str:
    """Chemin de l'artefact du modèle dans le run, ex. `model`, depuis la source de la version."""
    marker = f"{run_id}/artifacts/"
    if marker in source:
        return source.split(marker, 1)[1]
    if source.startswith(f"runs:/{run_id}/"):
        return source[len(f"runs:/{run_id}/"):]
    raise ValueError(f"source de version inattendue : {source}")


def migrate_model(src: MlflowClient, dst: MlflowClient, name: str) -> None:
    versions = sorted(src.search_model_versions(f"name='{name}'"), key=lambda v: int(v.version))
    if not versions:
        log(f"{name} : aucune version locale")
        return
    if not dst.search_registered_models(f"name='{name}'"):
        dst.create_registered_model(name)
    existing = {int(v.version): v for v in dst.search_model_versions(f"name='{name}'")}
    for v in versions:
        number = int(v.version)
        new_run = copy_run(src, dst, v.run_id)
        if number in existing:
            if existing[number].run_id != new_run:
                raise RuntimeError(f"{name}-v{number} existe déjà sur le serveur avec un autre run "
                                   f"({existing[number].run_id}) : registre cible à vider d'abord")
            log(f"{name}-v{number} déjà présent")
            continue
        if number != len(existing) + 1:
            raise RuntimeError(f"{name}-v{number} : le serveur attribuerait le numéro {len(existing) + 1}")
        mv = dst.create_model_version(name, f"runs:/{new_run}/{artifact_subpath(v.source, v.run_id)}",
                                      run_id=new_run)
        if int(mv.version) != number:
            raise RuntimeError(f"{name} : version {mv.version} créée au lieu de {number}")
        existing[number] = mv
        log(f"{name}-v{number} enregistré (run {new_run})")
    for alias, number in src.get_registered_model(name).aliases.items():
        dst.set_registered_model_alias(name, alias, number)
        log(f"{name} : alias {alias} → v{number}")


def main() -> int:
    p = argparse.ArgumentParser(description="Copie le registre MLflow local vers le serveur de S")
    p.add_argument("--source", default="file:" + os.path.abspath("mlruns"), help="défaut : file:mlruns")
    p.add_argument("--target", default=os.environ.get("MLFLOW_TRACKING_URI"),
                   help="serveur cible ; défaut : MLFLOW_TRACKING_URI")
    args = p.parse_args()
    if not args.target or args.target.startswith("file:"):
        raise SystemExit("--target : adresse du serveur MLflow attendue (ex. http://mlflow:5000)")
    # Les artefacts du serveur (mlflow-artifacts:/...) se résolvent avec l'URI de suivi globale.
    mlflow.set_tracking_uri(args.target)
    src, dst = MlflowClient(args.source), MlflowClient(args.target)
    log(f"{args.source} → {args.target}")
    for name in MODELS:
        migrate_model(src, dst, name)
    for name in MODELS:
        rm = dst.get_registered_model(name)
        log(f"cible · {name} : versions {sorted(int(v.version) for v in dst.search_model_versions(f'name={name!r}'))}"
            f" · alias {dict(rm.aliases)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
