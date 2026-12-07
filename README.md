# ModelWatch

Surveillance prédictive d'un modèle de durée de trajet (NYC Taxi) en production : erreur, dérive des données et alerte avant dépassement d'un seuil métier.

Projet du cours *Processus Décisionnel BigData* — EMSI S9 — OUAFRI Manal, BENHIMA Hajar, CHAIR Salma.

**Pilotage du projet (tâches, répartition, avancement) : voir [`tasks.md`](tasks.md).**

## Arborescence

```
docker/                 docker-compose (compose.core.yml = socle, compose.ops.yml = Airflow/MLflow/Superset/Grafana)
scripts/                téléchargement des données, utilitaires
data/                   données locales (non versionnées)
ingestion/replay/       rejeu des trajets 2025 dans PostgreSQL
ingestion/connectors/   configuration Debezium / Kafka Connect
spark/common/           logique partagée batch + streaming (schéma, nettoyage, trip_id)
spark/bronze|silver|gold/  jobs du médaillon
quality/great_expectations/  suites et checkpoints GE
ml/training|scoring|monitoring/  modèles MLlib, scoring, MAE/PSI
airflow/dags/           DAG d'orchestration
dashboards/superset|grafana/  exports des dashboards
governance/             catalogue de métadonnées, RGPD
docs/                   architecture, rapport, soutenance
```

## Lancement

À compléter (T4.6).

## Services ops (T0.7)

`docker/compose.ops.yml` démarre seul, avec ou sans le socle (`compose.core.yml`) : il a son propre
PostgreSQL de métadonnées. Remplir dans `.env` : `POSTGRES_USER`, `POSTGRES_PASSWORD`,
`AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY`, `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD`,
`GRAFANA_ADMIN_PASSWORD` (clés : `openssl rand -hex 32`).

```bash
docker compose -f docker/compose.ops.yml up -d --build          # tout (1er lancement : quelques minutes)
docker compose -f docker/compose.ops.yml up -d --build mlflow   # un seul service, pour économiser la RAM
docker compose -f docker/compose.ops.yml ps                     # état et santé
```

| Service | URL | Compte |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `AIRFLOW_ADMIN_PASSWORD` |
| MLflow | http://localhost:5050 | — |
| Superset | http://localhost:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Grafana | http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| PostgreSQL ops | `localhost:5434` (bases `airflow`, `mlflow`, `superset`, `modelwatch`) | `POSTGRES_USER` |

- MLflow : 5050 côté hôte, car le port 5000 est pris par AirPlay sur macOS. Depuis les conteneurs
  Spark : `MLFLOW_TRACKING_URI=http://mlflow:5000` (réseau `modelwatch`).
- Linux uniquement : lancer avec `AIRFLOW_UID=$(id -u) DOCKER_GID=$(stat -c %g /var/run/docker.sock)`
  devant `docker compose`, pour les droits sur `airflow/logs/` et le socket Docker.
- Le mot de passe Grafana n'est lu qu'au premier démarrage (ensuite il est dans le volume).

## Tables de test gold.* (T0.8)

`scripts/mock_gold.py` génère `gold.predictions`, `gold.monitoring_hourly` et `gold.model_versions` au
format du contrat, dans `lakehouse/mock/gold_<table>` (1er/12/2024 – 28/02/2025, dérive à partir du
05/01/2025). Déterministe : relancer réécrit les mêmes tables.

```bash
docker compose -f docker/compose.core.yml exec spark-master spark-submit scripts/mock_gold.py  # conteneur Spark
python scripts/mock_gold.py                                                                     # ou venv local
```
