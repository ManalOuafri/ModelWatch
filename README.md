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
