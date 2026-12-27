# 6. Orchestration et restitution

*Auteure : Salma CHAIR (bloc Plateforme et restitution).*

## 6.1 Services de la plateforme

La plateforme de restitution est décrite dans `docker/compose.ops.yml`, indépendant du socle de
données (`compose.core.yml`) : il démarre seul, avec son propre PostgreSQL de métadonnées, et rejoint
le réseau Docker `modelwatch` partagé avec le socle. Chaque service peut être lancé séparément pour
économiser la mémoire d'un poste étudiant (D-02).

| Service | Version (D-01) | Rôle | Accès |
|---|---|---|---|
| PostgreSQL ops | 16.16 | métadonnées d'Airflow, MLflow, Superset + base `modelwatch` (schéma `serving`) | `localhost:5434` |
| MLflow | 2.22.4 | suivi des runs et registre des modèles (backend PostgreSQL, artefacts servis par MLflow) | http://localhost:5050 |
| Airflow | 2.11.2 | orchestration de la chaîne batch | http://localhost:8080 |
| Superset | 4.1.4 | tableau de bord métier | http://localhost:8088 |
| Grafana | 12.4.16 | monitoring temps réel | http://localhost:3000 |

Aucun secret n'est écrit dans les fichiers versionnés : les mots de passe et clés sont lus dans `.env`
et les URL de connexion sont construites au démarrage par `docker/ops/db_url.py`.

## 6.2 Orchestration avec Airflow

Le DAG `modelwatch_batch` (`airflow/dags/modelwatch_dag.py`) enchaîne toutes les étapes batch du
contrat (§2.4) :

téléchargement → Bronze → Silver + Great Expectations → **contrôle GE bloquant** → réconciliation Gold
→ entraînement du modèle 1 (optionnel) → scoring → monitoring horaire → entraînement du modèle 2 et
second monitoring (optionnels) → cube Spark SQL → publication `serving`.

Le modèle 2 s'entraîne sur `gold.monitoring_hourly` : il passe donc après le scoring et le monitoring,
et le monitoring est relancé pour remplir `risk_score` avec ce modèle.

![Graphe du DAG modelwatch_batch](figures/airflow_dag.png)

*Figure : graphe du DAG `modelwatch_batch` dans Airflow (structure ; ce n'est pas un run).*

**État des tests.** L'ordre des tâches et l'arrêt de la chaîne en cas d'échec ont été vérifiés avec
`dag.test` et une exécution Spark simulée. Les étapes ont été lancées une par une sur les données réelles
(test de bout en bout, T3.1). Le DAG complet a ensuite tourné d'un seul tenant dans l'interface le 21/12/2026,
sur l'échantillon avec la grille `smoke` (13 min 07). Le 22/12, il a aussi réussi sur les données réelles, avec
la même grille, depuis un clone propre (T3.1).

![Run réussi du DAG modelwatch_batch](figures/airflow_run_vert.jpg)

*Figure : run réussi de `modelwatch_batch`, le 21/12/2026, sur l'échantillon. Le téléchargement (en rose) est sauté :
les données étaient déjà présentes.*

Le DAG `modelwatch_publication` a aussi été exécuté dans Airflow, sur les tables Gold réelles :

![Run réussi du DAG modelwatch_publication](figures/airflow_publication.jpg)

*Figure : run réussi de `modelwatch_publication`, le 21/12/2026. Le premier essai (en rouge) a été arrêté
faute de mémoire (code 137) ; après l'arrêt des services inutiles à cette étape, le second a réussi en moins d'une minute.*

Trois choix de conception :

1. **Airflow pilote, Spark exécute.** Les jobs tournent dans le conteneur `spark-master` du socle
   (Python 3.10, jars Delta) ; chaque tâche y fait un `docker exec` par le socket Docker, avec le SDK
   Python du provider Docker. On évite ainsi d'installer Spark dans Airflow (Python 3.11) et d'avoir
   deux environnements à maintenir.
2. **Contrat de points d'entrée.** Chaque étape correspond à un script du §2.4, idempotent, qui sort
   avec un code ≠ 0 en cas d'erreur. Tant qu'un script n'existe pas, la tâche fait un `echo` : le DAG a
   pu être écrit et testé avant les jobs des autres blocs, puis s'est « rempli » sans modification au
   fur et à mesure des fusions dans `main`.
3. **Qualité bloquante.** `quality/run_checks.py --layer silver` échoue dès qu'une ligne viole une
   règle : la suite (Gold, ML, dashboards) ne part pas sur des données invalides.

Le DAG est déclenché à la main (démo), avec des paramètres : télécharger ou non les données,
réentraîner ou non (de 15 min à plusieurs heures selon la grille), source des jobs ML. Un second DAG léger, `modelwatch_publication`,
republie seulement `serving` pour rafraîchir les dashboards. Les jobs continus (rejeu, Bronze/Silver
streaming, scoring streaming) ne sont pas dans Airflow : ce sont des services Docker qui tournent en
permanence (D-07), Airflow n'étant pas fait pour des tâches sans fin.

## 6.3 Publication vers PostgreSQL (`serving`)

Superset et Grafana ne lisent pas le lakehouse : `scripts/publish_serving.py` copie les tables Gold
utiles dans le schéma `serving` de PostgreSQL.

- `serving.monitoring_hourly`, `serving.model_versions`, `serving.zones` : copies des tables Gold ;
- `serving.predictions_minute` et `serving.scoring_activity` : agrégats par minute de
  `gold.predictions` (débit, MAE, biais, activité du scoring). **Aucune ligne par trajet ne sort du
  lakehouse.**
- Les tables sont vidées puis remplies (`TRUNCATE` + `INSERT`) : la publication est idempotente et les
  vues qui en dépendent restent en place.
- Les horodatages sont publiés en heure locale de New York sans fuseau (`TIMESTAMP_NTZ` →
  `timestamp`), cohérents avec la convention du contrat (§2.1).
- Le script lit les tables dans l'ordre Gold réel → historique de développement → échantillon →
  tables de test (T0.8). Les dashboards ont donc été construits sur des données de test au format du
  contrat, puis branchés sur le réel sans modification.

Les dashboards ne lisent que des **vues** (`serving.v_*`), qui retirent les cellules de moins de
10 trajets et ajoutent les libellés de zones et le seuil d'alerte de chaque version
(MAE de test × 1,3, D-06).

## 6.4 Superset : tableau de bord métier

Le dashboard « ModelWatch — décisions » traduit chaque KPI en décision :

| KPI | Graphique | Décision |
|---|---|---|
| MAE / RMSE par version, zone, heure | MAE par version et par jour, avec le seuil | promouvoir une version |
| Dérive PSI | PSI moyen et maximal par jour | examiner un changement de trafic |
| Risque de dégradation (modèle 2) | risque moyen, tendance | planifier un réentraînement |
| Erreur au-delà du seuil | heures en alerte par jour, zones à examiner | suspendre le modèle |

Filtres : version, zone, arrondissement, période. Un tableau de la MAE par zone
montre où le modèle se trompe (l'aéroport JFK, notamment, cumule beaucoup de trajets et une MAE élevée).

![Superset : risque, heures en alerte, MAE et seuil](figures/superset_kpi.jpg)

*Figure : dashboard Superset, 04/12/2024 – 28/02/2025, données réelles — risque du modèle 2, heures en
alerte par jour et MAE de v1 comparée au seuil.*

![Superset : MAE par version, PSI, zones](figures/superset_versions_zones.jpg)

*Figure : même dashboard — MAE par version, PSI et zones. `duration_gbt-v2` passe sous v1 en février. Les
MAE les plus élevées sont celles de zones avec très peu de trajets : elles sont à lire avec prudence.*

## 6.5 Grafana : monitoring temps réel

Le dashboard « ModelWatch — monitoring temps réel » est provisionné au démarrage
(`dashboards/grafana/`) : source de données et panneaux sont du code versionné, rien n'est configuré
à la main. Il se rafraîchit toutes les 10 s :

- état d'alerte courant et nombre d'heures en alerte ;
- MAE horaire comparée au seuil métier ;
- PSI horaire avec les seuils 0,1 (dérive modérée) et 0,25 (forte) ;
- MAE glissante sur 60 min et **biais glissant sur 24 h** (prédit − réel), calculés en SQL par des
  fenêtres `RANGE` sur l'agrégat à la minute ;
- débit de trajets par minute et activité du scoring ;
- risque de dégradation (seuil 0,7) et chronologie des alertes heure par heure ;
- tableau des zones en alerte.

Les captures ci-dessous portent sur les tables Gold réelles publiées dans `serving` (230 276 lignes de
monitoring, du 04/12/2024 au 28/02/2025), pour `duration_gbt-v1`. Sur la période affichée (28/12 – 20/01),
428 heures sur 553 sont en alerte, alors que la MAE horaire dépasse rarement le seuil : c'est le biais
glissant sur 24 h de la règle D-06 qui déclenche l'alerte. Elle devient presque continue dès le 02/01,
avant le péage de congestion du 05/01 : l'effet des fêtes et celui du péage se superposent (§5.6), et le
dashboard ne permet pas à lui seul de les séparer.

![Grafana : état d'alerte, MAE, PSI](figures/grafana_alerte.jpg)

*Figure : dashboard Grafana, 28/12/2024 – 20/01/2025, données réelles — état d'alerte, MAE et PSI.*

![Grafana : biais, risque, chronologie des alertes, zones](figures/grafana_zones.jpg)

*Figure : même période — biais glissant, risque du modèle 2, alertes heure par heure et zones en alerte.
La baisse du débit au 01/01 vient de l'échantillon : le flux 2025 ne rejoue que 15 % des trajets (D-02).*

**Limite.** Le lag et le débit Kafka ne sont pas affichés : il faudrait un exporteur Prometheus
(kafka-exporter) et une source Prometheus, non ajoutés faute de mémoire sur un poste de développement.
Le débit est mesuré en aval, sur les trajets scorés.

---

# 7. Gouvernance, sécurité et RGPD

*Auteure : Salma CHAIR.*

## 7.1 Catalogue de métadonnées (D-04)

OpenMetadata et DataHub demandent plusieurs services lourds (Elasticsearch, Kafka, base dédiée),
incompatibles avec une machine de 8 Go qui fait déjà tourner Spark, Kafka et Airflow. Nous avons
choisi un **catalogue versionné généré à partir du code** :

- les colonnes, types et nullabilité sont lus dans `spark/common/contracts.py` (et dans les schémas
  Bronze et quarantaine) : le catalogue ne peut pas diverger du contrat ;
- les métadonnées que le code ne connaît pas sont écrites à la main dans
  `governance/catalog_meta.yml` : propriétaire, source, description, règles qualité, rétention,
  accès, niveau de données personnelles, tables amont ;
- `governance/build_catalog.py` produit `catalog.yml` et une page `catalog.html` avec le **lignage**
  sources → Bronze → Silver → Gold → `serving` → dashboards (diagramme Mermaid). Le script refuse de
  tourner si une table du contrat n'a pas de fiche, et `--check` signale un catalogue pas à jour.

Le catalogue couvre 20 objets : les 6 tables du contrat, Bronze, la quarantaine, les 5 tables et
7 vues de `serving`.

![Lignage des données](figures/lignage.png)

*Figure : lignage généré par `governance/build_catalog.py`, des sources aux dashboards.*

## 7.2 Sécurité

**Rôles PostgreSQL** (créés et vérifiés par la publication) :

| Rôle | Droits | Utilisé par |
|---|---|---|
| `mw_ingestion` | écriture dans `serving` | jobs de publication |
| `mw_analyste` | lecture de tout `serving` | analyse, SQL |
| `mw_lecture` | lecture des seules vues masquées `serving.v_*` | Superset, Grafana |

`PUBLIC` perd ses droits sur la base `modelwatch` et sur le schéma `public`, ainsi que la connexion
aux bases de métadonnées (`airflow`, `mlflow`, `superset`). À chaque publication, le script se
connecte en `mw_lecture` et vérifie qu'il lit les vues, qu'aucune cellule de moins de 10 trajets n'est
visible, et que la table brute `serving.monitoring_hourly` est refusée ; sinon il échoue.

**Applications.** Superset : rôle Gamma (lecture des dashboards, sans SQL Lab) pour le responsable
MLOps. Grafana : rôle Viewer, inscription et accès anonyme désactivés, source de données en
`mw_lecture`.

**Secrets.** Mots de passe, clés de session Airflow/Superset et sel du `trip_id` uniquement dans
`.env` (ignoré par Git, `.env.example` sans valeurs). Le mot de passe de Grafana vers PostgreSQL est
injecté par variable d'environnement dans le fichier de provisioning.

## 7.3 RGPD

Le détail est dans `governance/rgpd.md` ; les points principaux :

- **Finalité** : surveiller un modèle, pas des personnes. Aucune décision n'est prise sur un passager
  ou un chauffeur ; les décisions portent sur le modèle et restent humaines.
- **Minimisation** : zones TLC au lieu de coordonnées ; Silver ne garde que les colonnes utiles au
  modèle ; seuls des agrégats sont publiés.
- **Pseudonymisation** : `trip_id` = SHA-256 salé, sel secret de 256 bits hors Git. C'est une
  pseudonymisation, pas une anonymisation : Silver et Gold restent des données personnelles et ne
  sont accessibles qu'aux jobs.
- **Leçon du cas NYC 2014** : la TLC avait haché les numéros de licence en MD5 sans sel ; l'espace des
  valeurs étant petit, le hachage a été inversé et, croisés avec des photos, des trajets de célébrités
  ont été retrouvés. D'où le sel, les zones au lieu du GPS, et le masquage des petits groupes.
- **Masquage k = 10** : toute cellule de moins de 10 trajets est retirée des vues lues par les
  dashboards.
- **Conservation** : Bronze et quarantaine 90 jours ; Silver et Gold pour la durée du projet ;
  `serving` remplacé à chaque publication ; versions de modèles conservées pour la traçabilité.
- **Droits** : effacement possible en recalculant le `trip_id` avec le sel puis `DELETE` + `VACUUM`
  Delta ; les agrégats publiés ne permettent pas d'isoler une personne.

**Limites.** Le masquage par seuil ne protège pas contre les attaques par différence (comparer deux
agrégats qui ne diffèrent que d'un trajet) ; une confidentialité différentielle serait la suite
logique. La purge automatique de Bronze à 90 jours est spécifiée mais pas encore planifiée dans
Airflow.
