# ModelWatch

**Surveillance continue d'un modèle de prédiction de la durée des trajets de taxi à New York.**
Un modèle de machine learning se dégrade dès que les données réelles s'éloignent de ses données
d'entraînement. ModelWatch mesure chaque heure l'erreur, le biais et la dérive des données du
modèle, alerte avant le dépassement d'un seuil métier et aide le responsable MLOps à décider :
garder, réentraîner, promouvoir une nouvelle version ou suspendre le modèle. Le cas étudié est
réel : le péage de congestion de Manhattan, en vigueur depuis le 5 janvier 2025.

Projet du module **Processus décisionnel** — EMSI, filière Intelligence Artificielle et Data
Science, 4ᵉ année du cycle ingénieur — encadré par **Pr. MDARBI Fatima Ezzahra**.

| Membre | Bloc |
|---|---|
| **OUAFRI Manal** | Données : socle Docker, ingestion batch et CDC, Bronze, Silver, Great Expectations, réconciliation Gold |
| **BENHIMA Hajar** | ML et monitoring : features, modèles 1 et 2, scoring, monitoring, MLflow, cube Spark SQL |
| **CHAIR Salma** | Plateforme et restitution : Airflow, publication, Superset, Grafana, sécurité, catalogue, RGPD |

## Livrables

| Livrable | Emplacement |
|---|---|
| Rapport (PDF) | [`docs/rapport/Rapport_ModelWatch.pdf`](docs/rapport/Rapport_ModelWatch.pdf) — sources LaTeX dans [`docs/rapport/latex/`](docs/rapport/latex/) |
| Présentation | [`docs/soutenance/ModelWatch_V8_La_Course_video2.pdf`](docs/soutenance/ModelWatch_V8_La_Course_video2.pdf) |
| Vidéo de la démo (2 min 14) | [`docs/soutenance/ModelWatch_demo.mp4`](docs/soutenance/ModelWatch_demo.mp4) |
| Schéma d'architecture | [`docs/architecture/`](docs/architecture/) |
| Captures des tableaux de bord | [`docs/screens/`](docs/screens/) |
| Fiche de contribution | [`docs/contributions.md`](docs/contributions.md) |

## Architecture

![Architecture ModelWatch](docs/architecture/architecture.png)

Architecture **Lambda** organisée en **médaillon** (Bronze → Silver → Gold) sur **Delta Lake** :

- **Chemin batch** : l'historique d'octobre à décembre 2024 (11 millions de trajets, fichiers
  Parquet de la TLC) est lu par Spark.
- **Chemin temps réel** : les trajets de janvier et février 2025 sont rejoués dans PostgreSQL,
  captés par Debezium (CDC), transportés par Kafka et traités par Spark Structured Streaming.
- Les deux chemins partagent le même code de nettoyage (`spark/common/`). Great Expectations
  bloque la chaîne batch si une règle de qualité échoue, et les deux chemins sont réconciliés
  dans Gold par un `MERGE` Delta idempotent.
- Deux modèles Spark MLlib, suivis dans MLflow : la durée du trajet (GBT) et le risque que
  l'erreur dépasse le seuil l'heure suivante (régression logistique). Un cube Spark SQL sert à
  l'analyse.
- Airflow orchestre la chaîne batch ; les indicateurs sont publiés dans PostgreSQL (vues
  masquées sous 10 trajets) et lus par Superset (décisions) et Grafana (temps réel).

Le schéma est expliqué dans [`docs/architecture/README.md`](docs/architecture/README.md) et dans
le chapitre 2 du rapport.

Versions figées (aucune image `latest`) :

| Composant | Version | Composant | Version |
|---|---|---|---|
| Spark (Scala 2.12, Java 17) | 3.5.10 | Airflow | 2.11.2 |
| Delta Lake | 3.3.3 | MLflow | 2.22.4 |
| Kafka (mode KRaft) | 3.9.2 | Great Expectations | 1.25.0 |
| Debezium (Kafka Connect) | 2.7.4 | Superset | 4.1.4 |
| PostgreSQL | 16.16 | Grafana | 12.4.16 |

## Structure du dépôt

```
docker/                 docker-compose (compose.core.yml = socle, compose.ops.yml = Airflow/MLflow/Superset/Grafana)
scripts/                téléchargement des données, publication vers PostgreSQL, utilitaires
data/                   données locales (non versionnées)
ingestion/replay/       rejeu des trajets 2025 dans PostgreSQL
ingestion/connectors/   configuration Debezium / Kafka Connect
spark/common/           logique partagée batch + streaming (contrat des tables, nettoyage, trip_id)
spark/bronze|silver|gold/  jobs du médaillon et cube Spark SQL
quality/                suites et contrôles Great Expectations
ml/training|scoring|monitoring/  modèles MLlib, scoring, MAE/biais/PSI
airflow/dags/           DAG d'orchestration
dashboards/superset|grafana/  tableaux de bord (configuration versionnée)
governance/             catalogue de métadonnées, lignage, RGPD
docs/architecture/      schéma d'architecture
docs/rapport/           rapport PDF, sources LaTeX et figures
docs/soutenance/        présentation et vidéo de la démo
docs/screens/           captures des tableaux de bord
```

## Prérequis

- **Docker** (Docker Desktop sous Windows et macOS) avec **8 Go de RAM** alloués au minimum ;
- **Git** et un shell **bash** (Git Bash sous Windows) ;
- environ **10 Go** d'espace disque.

Aucun Python ni Java à installer sur la machine : les jobs Spark tournent dans le conteneur
`spark-master`. Testé sous Windows 11 (16 Go, dont 10 alloués à Docker) et sous macOS.

**Arrêter les autres conteneurs Docker** (`docker ps`) : le socle et un job Spark utilisent
environ 4 Go de la RAM allouée à Docker ; s'il en manque, la machine virtuelle de Docker utilise
le swap et les jobs Spark se bloquent (exécuteurs déconnectés du driver). Toutes les commandes se
lancent **depuis la racine du dépôt**.

## Lancement

### 1. Configuration

```bash
git clone https://github.com/ManalOuafri/ModelWatch.git && cd ModelWatch
cp .env.example .env
```

Remplir `.env` : au minimum `POSTGRES_USER`, `POSTGRES_PASSWORD` et `TRIP_ID_SALT` (chaîne
aléatoire, ex. `openssl rand -hex 32`, à garder secrète : elle pseudonymise le `trip_id`). Les
autres valeurs servent aux services de la plateforme (étape 6). `.env` n'est jamais versionné.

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
d'abord le serveur (voir « Services et accès ») :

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

### 6. Orchestration et tableaux de bord

Remplir dans `.env` les secrets des services de la plateforme : `AIRFLOW_ADMIN_PASSWORD`,
`AIRFLOW_SECRET_KEY`, `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD`, `GRAFANA_ADMIN_PASSWORD`
(clés : `openssl rand -hex 32`) et les mots de passe des rôles PostgreSQL
`PG_ROLE_INGESTION_PASSWORD`, `PG_ROLE_ANALYSTE_PASSWORD`, `PG_ROLE_LECTURE_PASSWORD` (le rôle
lecture sert à Superset et Grafana). Le socle (étape 3) doit tourner : Airflow lance les jobs
dans son conteneur `spark-master`.

```bash
docker compose -f docker/compose.ops.yml up -d --build    # Airflow, MLflow, Superset, Grafana (quelques minutes)
```

**Chaîne batch complète** : dans Airflow (http://localhost:8080), activer le DAG
`modelwatch_batch` (interrupteur à gauche de son nom : les DAG sont en pause au départ, et un run
déclenché en pause reste en attente), puis *Trigger DAG w/ config*. Au premier lancement, le
registre MLflow est vide : cocher `run_training` (et `training_grid` = `smoke` pour un essai
rapide). Le DAG enchaîne Bronze → Silver + GE → Gold → modèles → scoring → monitoring → cube →
publication dans le schéma `serving` (vues masquées < 10 trajets, rôles). Ensuite,
`modelwatch_publication` republie seul.

**Tableaux de bord** :

```bash
docker compose -f docker/compose.ops.yml exec -T superset python - < dashboards/superset/superset_setup.py
```

crée le tableau de bord Superset « ModelWatch — décisions » (http://localhost:8088). Grafana
(http://localhost:3000) est configuré au démarrage : tableau de bord « ModelWatch — tour de
contrôle (temps réel) ».

Mémoire : socle + services de la plateforme + un job Spark demandent plus de 8 Go. Le DAG
n'utilise que Spark : pendant son exécution, arrêter la chaîne temps réel, Kafka, Kafka Connect
et le PostgreSQL du socle (`docker compose -f docker/compose.core.yml stop replay bronze-stream
silver-stream connect kafka postgres`). Sous Windows, ne pas donner à Docker plus de ~10 Go sur
une machine de 16 Go : si Windows manque lui-même de mémoire, il fige la machine virtuelle de
Docker et Spark perd ses exécuteurs.

## Démo

Scénario de 5 à 7 minutes, une fois la chaîne lancée (étapes 1 à 6). La vidéo
[`docs/soutenance/ModelWatch_demo.mp4`](docs/soutenance/ModelWatch_demo.mp4) montre un
enregistrement réel de la chaîne.

1. **La donnée arrive en continu** (pendant le rejeu de l'étape 4). Le connecteur Debezium
   capte chaque insertion dans PostgreSQL, et chaque trajet devient un message Kafka :

   ```bash
   curl -s http://localhost:8083/connectors/trips_2025/status
   docker compose -f docker/compose.core.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server kafka:9092 --topic modelwatch.public.trips_2025 --max-messages 1
   docker compose -f docker/compose.core.yml logs --tail 20 silver-stream   # micro-lots Bronze → Silver
   ```

2. **Le modèle dérive** : dans Grafana, version `duration_gbt-v1`, période du 28/12/2024 au
   20/01/2025. L'état passe en **ALERTE · biais** : après le 05/01, la MAE reste sous le seuil
   mais le biais glissant passe d'environ −2 min à +3 min. Le modèle surestime désormais les
   durées.
3. **La décision** : dans Superset, le haut du tableau de bord donne la recommandation des 7 derniers
   jours (« Promouvoir duration_gbt-v2 en production ») et ses preuves : causes des alertes,
   comparaison v1 / v2 sur les mêmes trajets, zones les plus touchées.
4. **L'action** : la promotion reste une décision humaine. Elle déplace l'alias `production` du
   registre MLflow (http://localhost:5050) vers la version 2 :

   ```bash
   docker compose -f docker/compose.core.yml exec spark-master spark-submit ml/model_versions.py --promote duration_gbt-v2
   ```

   Après la republication (DAG `modelwatch_publication`), la version 2 apparaît en production
   dans Superset. Dans Grafana, sur la période du 10 au 28/02/2025, elle est à l'état **STABLE** :
   biais proche de zéro, 3 % d'heures en alerte.

## En cas de problème

- **Job Spark bloqué, exécuteurs « disassociated » ou « heartbeat timed out »** : mémoire
  insuffisante dans Docker. Arrêter les autres conteneurs (`docker ps`) et relancer le job (les
  jobs sont idempotents).
- **`--build` échoue sur `pip install` avec `CERTIFICATE_VERIFY_FAILED`** : un antivirus inspecte le
  HTTPS (ex. Avast, « Agent Web → analyse HTTPS ») et les conteneurs ne connaissent pas son
  certificat. Désactiver cette analyse le temps du build, puis la réactiver.
- **Port déjà utilisé** au démarrage : un autre conteneur ou service occupe un des ports listés en
  tête de `docker/compose.core.yml` ou `docker/compose.ops.yml` ; l'arrêter.

## Services et accès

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
| PostgreSQL de la plateforme | `localhost:5434` (bases `airflow`, `mlflow`, `superset`, `modelwatch`) | `POSTGRES_USER` |

- MLflow : 5050 côté hôte, car le port 5000 est pris par AirPlay sur macOS. Depuis les conteneurs
  Spark : `MLFLOW_TRACKING_URI=http://mlflow:5000` (réseau `modelwatch`).
- Linux uniquement : lancer avec `AIRFLOW_UID=$(id -u) DOCKER_GID=$(stat -c %g /var/run/docker.sock)`
  devant `docker compose`, pour les droits sur `airflow/logs/` et le socket Docker.
- Le mot de passe Grafana n'est lu qu'au premier démarrage (ensuite il est dans le volume).

## Données de test

`scripts/mock_gold.py` génère `gold.predictions`, `gold.monitoring_hourly` et `gold.model_versions` au
format du contrat, dans `lakehouse/mock/gold_<table>` (1er/12/2024 – 28/02/2025, dérive à partir du
05/01/2025). Déterministe : relancer réécrit les mêmes tables. Ces tables ont permis de construire
les tableaux de bord avant que la chaîne réelle soit prête.

```bash
docker compose -f docker/compose.core.yml exec spark-master spark-submit scripts/mock_gold.py  # conteneur Spark
python scripts/mock_gold.py                                                                     # ou venv local
```

## Organisation du projet

Le travail a été découpé en trois blocs indépendants, reliés par un contrat de tables écrit en
code (`spark/common/contracts.py`). Le pilotage (tâches, répartition, décisions, journal) est dans
[`tasks.md`](tasks.md) ; la contribution de chaque membre est résumée dans
[`docs/contributions.md`](docs/contributions.md).
