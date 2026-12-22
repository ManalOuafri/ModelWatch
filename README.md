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

Prérequis : Docker (Docker Desktop sous Windows et macOS, **8 Go de RAM** alloués au minimum),
Git, un shell bash (Git Bash sous Windows), environ 10 Go de disque. **Arrêter les autres
conteneurs Docker** (`docker ps`) : le socle et un job Spark utilisent environ 4 Go de la RAM
allouée à Docker ; s'il en manque, la machine virtuelle de Docker utilise le swap et les jobs
Spark se bloquent (exécuteurs déconnectés du driver). Toutes les commandes se
lancent **depuis la racine du repo**. Les jobs Spark tournent dans le conteneur `spark-master` :
aucun Python ni Java à installer sur la machine.

### 1. Configuration

```bash
git clone https://github.com/ManalOuafri/ModelWatch.git && cd ModelWatch
cp .env.example .env
```

Remplir `.env` : au minimum `POSTGRES_USER`, `POSTGRES_PASSWORD` et `TRIP_ID_SALT` (chaîne
aléatoire, ex. `openssl rand -hex 32`, à garder secrète : elle pseudonymise le `trip_id`). Les
autres valeurs servent aux services ops (voir plus bas). `.env` n'est jamais versionné.

### 2. Données

```bash
bash scripts/download_data.sh    # Parquet TLC oct. 2024 – fév. 2025 + zones, ~300 Mo dans data/raw/
```

### 3. Socle et chemin batch (2024)

```bash
docker compose -f docker/compose.core.yml up -d --build    # PostgreSQL, Kafka, Kafka Connect, Spark
docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/bronze/ingest_batch.py
docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/silver/build_silver.py --mode batch
docker compose -f docker/compose.core.yml exec spark-master spark-submit quality/run_checks.py --layer silver
docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/gold/reconcile.py
```

Résultat attendu : `bronze.trips` 11 148 511 lignes, `silver.trips` 10 822 569 trajets 2024
(2,86 % en quarantaine), contrôle GE réussi (code 0), puis `gold.trips` et `dim.zones` (265 zones).
Les tables Delta sont dans `lakehouse/` (non versionné).

### 4. Chemin temps réel (2025)

```bash
docker compose -f docker/compose.core.yml --profile streaming up -d --build
docker compose -f docker/compose.core.yml logs -f replay      # Ctrl+C pour quitter les logs
```

Le profil `streaming` crée la table source, enregistre le connecteur Debezium, puis lance le
rejeu (15 % des trajets de janv.–fév. 2025, ×600 : ~2 h 20) et les jobs continus Bronze et
Silver. Le rejeu reprend où il s'était arrêté après un arrêt. Il se termine par
`rejeu terminé : 1057916 trajets insérés` ; on réconcilie alors Gold :

```bash
docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/gold/reconcile.py
docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/silver/compact.py   # facultatif
```

Résultat attendu : `silver.trips` 1 029 464 trajets 2025 (2,69 % en quarantaine), `gold.trips`
11 852 033 trajets. Arrêter seulement la chaîne temps réel (le socle reste démarré ; un arrêt ou
un redémarrage reprend sans perte ni doublon grâce aux checkpoints) :

```bash
docker compose -f docker/compose.core.yml stop replay bronze-stream silver-stream
```

Tout arrêter, socle compris : `docker compose -f docker/compose.core.yml --profile streaming stop`.
Silver suit Bronze avec quelques micro-lots de retard : attendre une à deux minutes après la fin
du rejeu avant de réconcilier Gold.

### 5. Modèles, scoring, monitoring et cube

Les jobs ML enregistrent les modèles dans MLflow (`MLFLOW_TRACKING_URI` dans `.env`) : démarrer
d'abord le serveur (voir « Services ops ») :

```bash
docker compose -f docker/compose.ops.yml up -d --build mlflow
docker compose -f docker/compose.core.yml exec spark-master spark-submit ml/training/train_regression.py --source silver
docker compose -f docker/compose.core.yml exec spark-master spark-submit ml/scoring/score_batch.py --source silver
docker compose -f docker/compose.core.yml exec spark-master spark-submit ml/monitoring/compute_monitoring.py --source silver
docker compose -f docker/compose.core.yml exec spark-master spark-submit ml/training/train_classifier.py --source silver
docker compose -f docker/compose.core.yml exec spark-master spark-submit ml/monitoring/compute_monitoring.py --source silver
docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/gold/build_cube.py --source silver
```

Ordre au premier lancement : le modèle 2 s'entraîne sur `gold.monitoring_hourly`, produite par le
monitoring à partir des prédictions du modèle 1 ; le monitoring est donc relancé une fois le
modèle 2 enregistré, pour remplir `risk_score`.

Durée : avec la grille par défaut (`--grid quick`, deux GBT de 60 itérations sur ~8,7 M trajets),
l'entraînement du modèle 1 prend plusieurs heures avec le worker Spark du socle (2 cœurs,
2 Go, pour tenir dans 8 Go alloués à Docker). Pour un essai rapide de
la chaîne : `train_regression.py --source silver --grid smoke` (un GBT de 10 itérations, ~15 min).

Scoring en continu pendant un rejeu : ajouter le profil `scoring`
(`docker compose -f docker/compose.core.yml --profile streaming --profile scoring up -d`).

### 6. Orchestration et dashboards

Remplir dans `.env` les secrets des services ops : `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY`,
`SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD`, `GRAFANA_ADMIN_PASSWORD` (clés : `openssl rand -hex 32`)
et les mots de passe des rôles PostgreSQL `PG_ROLE_INGESTION_PASSWORD`, `PG_ROLE_ANALYSTE_PASSWORD`,
`PG_ROLE_LECTURE_PASSWORD` (le rôle lecture sert à Superset et Grafana). Le socle (étape 3) doit
tourner : Airflow lance les jobs dans son conteneur `spark-master`.

```bash
docker compose -f docker/compose.ops.yml up -d --build    # Airflow, MLflow, Superset, Grafana (quelques minutes)
```

**Chaîne batch complète** : dans Airflow (http://localhost:8080), activer le DAG
`modelwatch_batch` (interrupteur à gauche de son nom : les DAG sont en pause au départ, et un run
déclenché en pause reste en attente), puis *Trigger DAG w/ config*. Au premier lancement, le registre MLflow est vide : cocher
`run_training` (et `training_grid` = `smoke` pour un essai rapide). Le DAG enchaîne
Bronze → Silver + GE → Gold → modèles → scoring → monitoring → cube → publication dans le schéma
`serving` (vues masquées < 10 trajets, rôles). Ensuite, `modelwatch_publication` republie seul.

**Dashboards** :

```bash
docker compose -f docker/compose.ops.yml exec -T superset python - < dashboards/superset/superset_setup.py
```

crée le dashboard Superset « ModelWatch — décisions » (http://localhost:8088). Grafana
(http://localhost:3000) est configuré au démarrage : dashboard « ModelWatch — monitoring temps réel ».

Mémoire : socle + services ops + un job Spark demandent plus de 8 Go. Le DAG n'utilise que
Spark : pendant son exécution, arrêter la chaîne temps réel, Kafka, Kafka Connect et le PostgreSQL
du socle (`docker compose -f docker/compose.core.yml stop replay bronze-stream silver-stream connect
kafka postgres`). Sous Windows, ne pas donner à Docker plus de ~10 Go sur une machine de 16 Go :
si Windows manque lui-même de mémoire, il fige la machine virtuelle de Docker et Spark perd ses
exécuteurs.

### En cas de problème

- **Job Spark bloqué, exécuteurs « disassociated » ou « heartbeat timed out »** : mémoire
  insuffisante dans Docker. Arrêter les autres conteneurs (`docker ps`) et relancer le job (les
  jobs sont idempotents).
- **`--build` échoue sur `pip install` avec `CERTIFICATE_VERIFY_FAILED`** : un antivirus inspecte le
  HTTPS (ex. Avast, « Agent Web → analyse HTTPS ») et les conteneurs ne connaissent pas son
  certificat. Désactiver cette analyse le temps du build, puis la réactiver.
- **Port déjà utilisé** au démarrage : un autre conteneur ou service occupe un des ports listés en
  tête de `docker/compose.core.yml` ou `docker/compose.ops.yml` ; l'arrêter.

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
