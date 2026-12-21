"""DAG ModelWatch (bloc S, T1.9 + T2.11) : toute la chaîne batch du §2.4 de tasks.md.

    téléchargement → Bronze → Silver + GE → contrôle GE bloquant → réconciliation Gold
      → [entraînement modèle 1] → scoring batch → monitoring
      → [entraînement modèle 2 → monitoring avec risk_score] → cube
      → publication serving (PostgreSQL) → Superset / Grafana
    (entre crochets : seulement si run_training=true)

Le modèle 2 s'entraîne sur gold.monitoring_hourly : il passe donc après le scoring et le
monitoring, puis le monitoring est relancé pour remplir risk_score (bug trouvé en T3.1, §10).

Principes
- Les jobs Spark ne tournent pas dans Airflow (Python 3.11 ≠ 3.10 de l'image Spark, T0.5) :
  chaque tâche fait un `docker exec` dans le conteneur spark-master du socle
  (SPARK_MASTER_CONTAINER, socket Docker monté par docker/compose.ops.yml), via le SDK
  Python `docker` fourni par le provider Docker de l'image Airflow (pas besoin du binaire docker).
- Point d'entrée absent (script pas encore dans main) → la tâche fait un simple echo et réussit
  (règle du §2.4). Dès que le script arrive dans main, la tâche le lance, sans toucher au DAG.
- Code de sortie ≠ 0 → la tâche échoue et la suite ne part pas. Le contrôle GE Silver est
  bloquant (T2.11) : une ligne invalide arrête la chaîne avant Gold.
- Jobs continus (rejeu, Bronze/Silver streaming, scoring streaming) : hors DAG (D-07).
- Paramètres au déclenchement (Trigger DAG w/ config) :
    run_download   (false) : télécharger les Parquet TLC (inutile s'ils sont déjà dans data/raw)
    run_training   (false) : entraîner les modèles 1 et 2 (obligatoire si le registre MLflow est vide)
    training_grid  (quick) : grille du modèle 1 ; quick = plusieurs heures, smoke = essai rapide (~15 min)
    source         (auto)  : --source passé aux jobs de H (auto | silver | sample | raw_all)
    publish_source (auto)  : --source de la publication (auto | gold | dev | sample | mock)
"""

from __future__ import annotations

import os
import shlex
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

REPO = os.environ.get("MODELWATCH_HOME", "/opt/modelwatch")  # repo monté dans Airflow et dans Spark
SPARK_CONTAINER = os.environ.get("SPARK_MASTER_CONTAINER", "modelwatch-core-spark-master-1")
SPARK_REPO = "/opt/modelwatch"  # chemin du repo dans les conteneurs Spark (T0.5)
# Options spark-submit supplémentaires pour les gros volumes (T1.7 : --master local[6] --driver-memory 2500m).
SPARK_EXTRA = os.environ.get("MODELWATCH_SPARK_EXTRA", "")

H_SOURCE = "{{ params.source }}"
TRAINING_TIMEOUT = timedelta(hours=8)  # grille quick : plusieurs heures sur le worker 2 cœurs / 2 Go (T3.1)


def _exists(script: str) -> bool:
    return os.path.isfile(os.path.join(REPO, script))


def _stream_exec(container, cmd: list[str], env: dict[str, str] | None = None) -> int:
    """docker exec avec affichage des logs au fil de l'eau ; renvoie le code de sortie."""
    api = container.client.api
    exec_id = api.exec_create(container.id, cmd, workdir=SPARK_REPO, environment=env or {})["Id"]
    for chunk in api.exec_start(exec_id, stream=True):
        for line in chunk.decode("utf-8", errors="replace").splitlines():
            print(line, flush=True)
    return api.exec_inspect(exec_id)["ExitCode"]


def run_step(script: str, args: str = "", kind: str = "spark", optional_param: str | None = None, **context):
    """Lance un point d'entrée du §2.4, ou fait echo s'il n'existe pas encore."""
    params = context["params"]
    if optional_param and not params.get(optional_param, False):
        raise AirflowSkipException(f"{optional_param}=false : étape sautée (paramètre du DAG)")

    if not _exists(script):
        print(f"echo : {script} n'existe pas encore dans main, étape simulée (règle du §2.4)")
        return

    rendered = context["task"].render_template(args, context) if args else ""
    if kind == "bash":  # dans le conteneur Airflow lui-même (bash + curl, cf. T0.3)
        import subprocess

        print(f"[airflow] bash {script} {rendered}", flush=True)
        code = subprocess.run(["bash", script, *shlex.split(rendered)], cwd=REPO).returncode
        if code != 0:
            raise AirflowException(f"{script} s'est terminé avec le code {code}")
        return
    if kind == "python":
        cmd = ["python3", script] + shlex.split(rendered)
    else:
        cmd = ["spark-submit", *shlex.split(SPARK_EXTRA), script, *shlex.split(rendered)]
    print(f"[{SPARK_CONTAINER}] {' '.join(cmd)}", flush=True)

    try:
        import docker  # SDK fourni par apache-airflow-providers-docker (image officielle)
    except ImportError as e:  # pragma: no cover
        raise AirflowException("module python `docker` absent de l'image Airflow") from e
    try:
        container = docker.from_env().containers.get(SPARK_CONTAINER)
    except Exception as e:
        raise AirflowException(
            f"conteneur {SPARK_CONTAINER} introuvable : démarrer le socle "
            "(docker compose -f docker/compose.core.yml up -d)"
        ) from e
    code = _stream_exec(container, cmd)
    if code != 0:
        raise AirflowException(f"{script} s'est terminé avec le code {code}")


default_args = {
    "owner": "salma",
    "retries": 0,  # jobs idempotents : on relance à la main après correction
    "execution_timeout": timedelta(hours=2),
}

with DAG(
    dag_id="modelwatch_batch",
    description="ModelWatch : chaîne batch Bronze → Silver → Gold → ML → serving (§2.4)",
    start_date=datetime(2026, 12, 1),
    schedule=None,  # déclenché à la main (démo) ; @daily possible en production
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["modelwatch", "bigdata", "emsi"],
    params={
        "run_download": Param(False, type="boolean", description="Télécharger les Parquet TLC"),
        "run_training": Param(False, type="boolean", description="Réentraîner les modèles 1 et 2"),
        "training_grid": Param("quick", enum=["quick", "smoke"],
                               description="Grille du modèle 1 (smoke = essai rapide)"),
        "source": Param("auto", enum=["auto", "silver", "sample", "raw_all"],
                        description="--source des jobs ML (H)"),
        "publish_source": Param("auto", enum=["auto", "gold", "dev", "sample", "mock"],
                                description="Tables publiées dans serving"),
    },
    doc_md=__doc__,
) as dag:

    def step(task_id: str, script: str, args: str = "", kind: str = "spark",
             optional_param: str | None = None, trigger_rule: str = "all_success",
             doc: str = "", timeout: timedelta | None = None) -> PythonOperator:
        return PythonOperator(
            task_id=task_id,
            python_callable=run_step,
            op_kwargs={"script": script, "args": args, "kind": kind, "optional_param": optional_param},
            trigger_rule=trigger_rule,
            execution_timeout=timeout or default_args["execution_timeout"],
            doc_md=doc or f"`{script} {args}`",
        )

    start = EmptyOperator(task_id="start")

    download = step("telechargement", "scripts/download_data.sh", kind="bash",
                    optional_param="run_download", doc="M · Parquet TLC + zones (T0.3)")
    bronze = step("bronze_batch", "spark/bronze/ingest_batch.py", trigger_rule="none_failed",
                  doc="M · Parquet 2024 → bronze.trips (T1.4)")
    silver = step("silver_batch_ge", "spark/silver/build_silver.py", "--mode batch",
                  doc="M · Bronze → silver.trips + quarantaine (T1.6)")
    ge_check = step("controle_ge_silver", "quality/run_checks.py", "--layer silver",
                    doc="M · contrôle GE **bloquant** : code 1 si une ligne échoue (T1.5)")
    reconcile = step("reconciliation_gold", "spark/gold/reconcile.py",
                     doc="M · MERGE silver → gold.trips, frontière 01/01/2025 (T2.1)")

    train_reg = step("entrainement_modele1", "ml/training/train_regression.py",
                     f"--source {H_SOURCE} --grid {{{{ params.training_grid }}}}",
                     optional_param="run_training", timeout=TRAINING_TIMEOUT, doc="H · GBT durée de trajet (T1.7, T2.3)")
    score = step("scoring_batch", "ml/scoring/score_batch.py", f"--source {H_SOURCE}",
                 trigger_rule="none_failed", doc="H · gold.predictions (T1.8)")
    monitoring = step("monitoring_horaire", "ml/monitoring/compute_monitoring.py", f"--source {H_SOURCE}",
                      doc="H · gold.monitoring_hourly : MAE, PSI, risk_score, alert D-06 (T2.5)")
    train_clf = step("entrainement_modele2", "ml/training/train_classifier.py", f"--source {H_SOURCE}",
                     optional_param="run_training", timeout=TRAINING_TIMEOUT,
                     doc="H · régression logistique risque de dégradation, lit gold.monitoring_hourly (T2.6)")
    monitoring_risk = step("monitoring_risk_score", "ml/monitoring/compute_monitoring.py",
                           f"--source {H_SOURCE}", optional_param="run_training",
                           doc="H · monitoring relancé : remplit risk_score avec le nouveau modèle 2")
    cube = step("cube_spark_sql", "spark/gold/build_cube.py", f"--source {H_SOURCE}",
                trigger_rule="none_failed", doc="H · cube Spark SQL (T2.7)")
    publish = step("publication_serving", "scripts/publish_serving.py",
                   "--source {{ params.publish_source }}",
                   doc="S · gold.* → PostgreSQL serving.* + vues masquées < 10 + rôles (T1.10, T2.10)")

    end = EmptyOperator(task_id="fin")

    start >> download >> bronze >> silver >> ge_check >> reconcile
    reconcile >> train_reg >> score >> monitoring
    monitoring >> train_clf >> monitoring_risk >> cube >> publish >> end


# DAG léger pour la démo : seulement la publication (tables de test ou Gold réel), ~1 min.
with DAG(
    dag_id="modelwatch_publication",
    description="ModelWatch : republier gold.* → serving.* (rafraîchir Superset et Grafana)",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["modelwatch", "serving"],
    params={"publish_source": Param("auto", enum=["auto", "gold", "dev", "sample", "mock"])},
) as dag_publication:
    PythonOperator(
        task_id="publication_serving",
        python_callable=run_step,
        op_kwargs={"script": "scripts/publish_serving.py", "args": "--source {{ params.publish_source }}"},
    )
