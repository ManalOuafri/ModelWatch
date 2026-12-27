# Architecture de ModelWatch

![Architecture ModelWatch](architecture.png)

Fichiers : `architecture.dot` (source Graphviz), `architecture.png` (image), `architecture.svg` (vectoriel, pour zoomer), `architecture.pdf` (vectoriel, inclus dans le rapport LaTeX).

## Lecture du schéma

Architecture **Lambda** organisée en **médaillon** (Bronze → Silver → Gold) sur **Delta Lake**. Les colonnes suivent le trajet de la donnée :

1. **Sources** : fichiers Parquet de la TLC de New York (taxis jaunes) et référentiel des 265 zones.
2. **Ingestion**
   - *Chemin batch (bleu)* : Parquet oct.–déc. 2024 lus par Spark.
   - *Chemin temps réel (orange)* : les trajets de janv.–fév. 2025 sont rejoués dans PostgreSQL (15 %, ×600, dans l'ordre d'arrivée), capturés par Debezium (CDC) et publiés dans Kafka, puis lus en continu par Spark Structured Streaming.
3. **Bronze** : une table, données brutes sans perte, avec leur lignage (fichier source, offset Kafka, opération CDC).
4. **Silver** : le **même code de nettoyage** (`spark/common`) pour les deux chemins : typage, 10 règles de qualité, identifiant de trajet salé, déduplication. Les lignes rejetées vont en quarantaine avec la règle en cause. Une suite **Great Expectations** contrôle l'entrée de Silver ; en batch, elle est bloquante.
5. **Gold** : réconciliation des deux chemins par un `MERGE` Delta sur `trip_id`, frontière au 01/01/2025, idempotent ; référentiel des zones.
6. **Modèles et monitoring** : modèle 1 (durée du trajet) et modèle 2 (risque de dégradation), suivis dans le registre **MLflow** ; scoring batch et en continu ; monitoring horaire (MAE, biais, PSI, alerte) ; cube Spark SQL.
7. **Restitution** : publication de Gold vers le schéma `serving` de la base `modelwatch` (PostgreSQL `ops-postgres`), avec des vues qui masquent les cellules de moins de 10 trajets, lu par **Superset** (KPI métier) et **Grafana** (temps réel, alertes).

**Airflow** orchestre les étapes batch ; les jobs continus (rejeu, Bronze et Silver en flux, scoring en flux) tournent comme services Docker.

**Gouvernance** (`governance/`) : catalogue `catalog.yml` + `catalog.html`, généré depuis le contrat des tables (colonnes, propriétaire, qualité, rétention, données personnelles, lignage) ; politique RGPD dans `rgpd.md`.

## Déploiement

| Fichier | Contenu |
|---|---|
| `docker/compose.core.yml` | PostgreSQL, Kafka (KRaft), Kafka Connect + Debezium, Spark master/worker ; profil `streaming` : rejeu, `bronze-stream`, `silver-stream` ; profil `scoring` : `score-stream` |
| `docker/compose.ops.yml` | Airflow, MLflow, Superset, Grafana, `ops-postgres` (bases `airflow`, `mlflow`, `superset` et `modelwatch`, qui porte le schéma `serving`) |

Les deux fichiers partagent le réseau Docker `modelwatch` ; le dossier `lakehouse/` (tables Delta) est monté dans les conteneurs Spark et Airflow. Versions : voir `tasks.md`, décision D-01.

## Régénérer les images

Depuis la racine du repo, avec Graphviz installé :

```bash
dot -Tpng -Gdpi=110 docs/architecture/architecture.dot -o docs/architecture/architecture.png
dot -Tsvg docs/architecture/architecture.dot -o docs/architecture/architecture.svg
dot -Tpdf docs/architecture/architecture.dot -o docs/architecture/architecture.pdf   # version vectorielle utilisée par le rapport LaTeX
```
