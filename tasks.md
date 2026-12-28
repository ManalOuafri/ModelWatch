# ModelWatch — tasks.md

> Fichier de pilotage du projet : contexte, exigences, répartition, contrat des tables, avancement et traçabilité.
> **Règle d'or : une tâche n'est pas finie tant que sa trace n'est pas écrite ici** (statut + ligne dans le Journal).

---

## 0. Résumé du projet

**Sujet.** Une compagnie de taxis prédit la durée des trajets avec un modèle ML. Quand le trafic change, l'erreur monte sans que personne ne s'en rende compte. ModelWatch mesure en continu l'erreur et la dérive des données, et alerte le responsable MLOps avant que l'erreur dépasse un seuil métier. Il peut alors maintenir, examiner ou réentraîner le modèle.

**Cours.** Processus Décisionnel BigData, EMSI S9.
**Livraison finale : dimanche 13/12/2026.**

**Données.**
| Source | Contenu | Volume | Accès | Rôle |
|---|---|---|---|---|
| NYC TLC Yellow Taxi oct.–déc. 2024 | trajets réels | ~9–11 M lignes | fichiers Parquet | chemin **batch** (historique, entraînement, référence de dérive) |
| NYC TLC Yellow Taxi janv.–fév. 2025 | trajets rejoués dans l'ordre chronologique | ~6 M lignes | PostgreSQL → Debezium → Kafka | chemin **temps réel** (CDC) |
| Référentiel des zones TLC | 265 zones | 265 lignes | CSV | dimension |
| Logs de prédiction | prédiction, durée réelle, version du modèle | 1 ligne / trajet scoré | produits par le pipeline | base du monitoring |

Dérive réelle attendue : **péage de congestion de Manhattan à partir du 05/01/2025**.

**Architecture.** Lambda organisée en médaillon (Bronze → Silver → Gold) sur Delta Lake.
- Batch : Parquet 2024 → Spark → Bronze → Silver → Gold
- Speed : PostgreSQL → Debezium → Kafka → Spark Structured Streaming → Bronze → Silver → Gold
- Réconciliation dans Gold : identifiant stable (hachage salé), frontière au 01/01/2025, `MERGE` Delta idempotent (rejouer un événement ne double pas les KPI).
- Consommation : cube Spark SQL, MLlib + MLflow, agrégats Gold publiés dans PostgreSQL → Superset (métier) et Grafana (temps réel).
- Orchestration : DAG Airflow (import batch, contrôles GE, entraînement, monitoring, publication). Les jobs streaming tournent en continu, hors DAG (voir D-07).

**Modèles (Spark MLlib).**
1. **Régression** (GBT ou Random Forest), une ligne = un trajet. Features connues au départ : heure, jour, zones départ/arrivée, passagers, agrégats par zone. Cible : durée en minutes. Évaluation : MAE et RMSE, comparées à une baseline par paire de zones.
2. **Classification** (Logistic Regression), une ligne = une fenêtre d'1 h par zone (voir D-03). Features : MAE récente, PSI, volume, valeurs manquantes. Cible : MAE > seuil l'heure suivante (0/1). Évaluation : rappel, précision, F1, PR-AUC, comparés à une règle de seuil.
- Découpage train/validation/test dans le temps, sans fuite d'information future. Tout est suivi dans MLflow.

**KPI → décision.**
| KPI | Décision |
|---|---|
| MAE/RMSE par version, zone, heure | promouvoir une version |
| Dérive PSI | examiner un changement de trafic |
| Risque de dégradation (modèle 2) | planifier un réentraînement |
| Erreur au-delà du seuil | suspendre le modèle |

**RGPD.** Localisation limitée aux 265 zones ; dashboards sur des agrégats, avec les cellules de moins de 10 trajets masquées ; identifiant de trajet = hachage salé, sel hors Git ; rôles séparés (ingestion / analyste / lecture) sur PostgreSQL, Superset et Grafana ; secrets dans `.env` non versionné ; catalogue (propriétaire, source, règles qualité, lignage) ; conservation Bronze 90 jours ; finalité et droits documentés.

---

## 1. Répartition : principe

On découpe le projet en **trois blocs indépendants**. Chaque bloc a **une seule responsable**, qui le construit seule de bout en bout. Les blocs ne communiquent que par des **tables dont le schéma est fixé à l'avance** (le contrat, §2).

| Initiales | Membre | Bloc | Produit (tables, jobs) | Consomme |
|---|---|---|---|---|
| **M** | OUAFRI Manal | **Données** : infra socle, ingestion batch + CDC, Bronze, Silver, Great Expectations, réconciliation Gold | `silver.trips`, `gold.trips`, échantillon `sample/silver_trips` | données TLC |
| **H** | BENHIMA Hajar | **ML et monitoring** : features, modèles 1 et 2, scoring, MAE/PSI, MLflow, cube Spark SQL | `gold.predictions`, `gold.monitoring_hourly`, `gold.model_versions`, vues du cube | `silver.trips` (contrat) |
| **S** | CHAIR Salma | **Plateforme et restitution** : services ops, Airflow, publication vers PostgreSQL, Superset, Grafana, sécurité, catalogue, RGPD | schéma `serving.*`, DAG, dashboards, catalogue | tables `gold.*` (contrat) + entrypoints (§2.4) |

### Pourquoi personne n'attend personne
1. **Le contrat est écrit le premier jour (T0.2)**, en code (`spark/common/contracts.py`) et dans ce fichier (§2). C'est la seule étape commune, et c'est une relecture, pas une attente.
2. **Chacune développe sur des données au format du contrat** avant que les vraies existent :
   - H travaille sur les Parquet bruts, puis sur l'échantillon Silver fourni par M dès le 08/12 ;
   - S génère elle-même de fausses tables `gold.*` à partir de `contracts.py` (T0.8).
3. **On branche le réel à des rendez-vous fixes** (§3). Si la productrice est en retard, la consommatrice continue sur ses données de test : elle n'est jamais bloquée.

### Pourquoi on n'aura pas de problèmes à l'intégration
- **Une seule source de vérité pour les schémas** : `spark/common/contracts.py`. Tout job qui lit ou écrit une table du contrat importe son schéma depuis ce fichier, et les données de test en sont générées automatiquement.
- **Un changement de contrat = annoncé aux consommatrices et validé par elles (message ou appel) avant le push** + une ligne dans le Journal. On ne renomme jamais une colonne en silence.
- **Les conventions sont communes** (§2.1) : fuseau horaire, unités, chemins, noms.
- **Chaque job a un point d'entrée standard** (§2.4), donc S peut écrire le DAG sans connaître le code des autres.
- **Chaque consommatrice vérifie ses entrées** : au début de chaque job, un contrôle de schéma contre `contracts.py` échoue clairement si la table ne respecte pas le contrat.

---

## 2. Contrat entre les blocs

> Valable à partir de la validation de T0.2. Toute modification est validée par les consommatrices de la table avant le push, et notée dans le Journal.

### 2.1 Conventions communes
- **Fuseau horaire :** les dates TLC sont en heure locale de New York sans fuseau. On garde l'heure locale et on fixe partout `spark.sql.session.timeZone = America/New_York`.
- **Type `timestamp` :** dans le contrat, `timestamp` = `TimestampType` (jamais `TIMESTAMP_NTZ`). Les Parquet TLC sont lus en `TIMESTAMP_NTZ` : Silver les convertit (même heure locale, session en `America/New_York`).
- **Unités :** durées en **minutes** (`double`), distances en **miles**, montants en **USD**.
- **Zones :** `int` de 1 à 265, identifiants TLC. `0` = toutes zones confondues dans les agrégats.
- **Identifiant :** `trip_id` = `sha256(concat_ws("|", sel, coalesce(vendor_id, ""), pickup_ts, dropoff_ts, pu_zone_id, do_zone_id))` en hexadécimal, timestamps au format `yyyy-MM-dd HH:mm:ss`. Le séparateur évite les collisions (`"1"+"23"` = `"12"+"3"`) et le `coalesce` évite un `trip_id` null quand `vendor_id` est null. Calculé **uniquement** par `spark/common`.
- **Chemins Delta :** `lakehouse/<couche>/<table>` (ex. `lakehouse/silver/trips`). Échantillons : `lakehouse/sample/<table>`.
- **Version de modèle :** `<nom>-v<n>` (ex. `duration_gbt-v1`), identique à la version du registre MLflow.
- **MLflow :** l'adresse vient de la variable `MLFLOW_TRACKING_URI`. En attendant le serveur de S, H utilise un dossier local `mlruns/` ; ensuite il suffit de changer la variable.
- **Noms :** `snake_case` partout. Colonnes techniques préfixées par `_` (`_ingestion_ts`, `_source`).

### 2.2 Tables produites par M (Données)

**`silver.trips`** — partitionnée par `pickup_date`
| Colonne | Type | Null ? | Description |
|---|---|---|---|
| trip_id | string | non | hachage salé (§2.1) |
| vendor_id | int | oui | |
| pickup_ts | timestamp | non | heure locale NY |
| dropoff_ts | timestamp | non | heure locale NY |
| pickup_date | date | non | partition |
| pu_zone_id | int | non | 1–265 |
| do_zone_id | int | non | 1–265 |
| passenger_count | int | oui | |
| trip_distance_mi | double | non | ≥ 0 |
| duration_min | double | non | entre 1 et 180 après contrôle GE |
| _source | string | non | `batch` ou `stream` |
| _ingestion_ts | timestamp | non | heure d'arrivée dans Bronze |

**`gold.trips`** — même schéma que `silver.trips`, réconcilié batch + speed par `MERGE` sur `trip_id` (frontière au 01/01/2025).

**`dim.zones`** — chemin `lakehouse/dim/zones`
| Colonne | Type | Null ? | Description |
|---|---|---|---|
| zone_id | int | non | 1–265 |
| borough | string | oui | « Unknown » / « N/A » possibles (zones 264–265) |
| zone | string | oui | |
| service_zone | string | oui | |

### 2.3 Tables produites par H (ML et monitoring)

**`gold.predictions`**
| Colonne | Type | Null ? | Description |
|---|---|---|---|
| trip_id | string | non | |
| model_version | string | non | ex. `duration_gbt-v1` |
| pickup_ts | timestamp | non | |
| pu_zone_id | int | non | |
| do_zone_id | int | non | |
| predicted_min | double | non | |
| actual_min | double | oui | null tant que le trajet n'est pas terminé |
| abs_error_min | double | oui | \|predicted − actual\| |
| scored_ts | timestamp | non | |

**`gold.monitoring_hourly`** — une ligne par heure × zone × version
| Colonne | Type | Null ? | Description |
|---|---|---|---|
| window_start | timestamp | non | début de l'heure |
| pu_zone_id | int | non | `0` = toutes zones |
| model_version | string | non | |
| n_trips | long | non | trajets scorés |
| n_with_actual | long | non | trajets dont la durée réelle est connue |
| coverage | double | non | `n_with_actual / n_trips` |
| mae | double | oui | null si `n_with_actual = 0` |
| rmse | double | oui | |
| psi | double | oui | dérive par rapport à la référence 2024 |
| risk_score | double | oui | probabilité du modèle 2 |
| alert | boolean | non | (D-06) (`n_with_actual` ≥ 30 **et** `mae > seuil`) **ou** (≥ 200 durées connues sur les 24 h glissantes de la zone **et** \|biais moyen 24 h\| > 2 min, biais = prédit − réel) ; seuil = MAE de test de la version × 1,3 ; `false` si `mae` est null |

**`gold.model_versions`**
| Colonne | Type | Null ? | Description |
|---|---|---|---|
| model_version | string | non | |
| model_type | string | non | `regression` ou `classification` |
| trained_at | timestamp | non | |
| train_period | string | non | ex. `2024-10-01/2024-11-30` |
| mae_test, rmse_test | double | oui | null pour la classification |
| f1_test, pr_auc_test | double | oui | null pour la régression |
| status | string | non | `candidate`, `production`, `retired` |

### 2.4 Points d'entrée des jobs (utilisés par le DAG de S)

Règles : chaque job est un script lancé par `spark-submit` ou `python`, **idempotent** (relancer ne double rien), qui se termine avec un code ≠ 0 en cas d'erreur et écrit ses logs sur la sortie standard. Tant qu'un script n'existe pas, la tâche du DAG fait un simple `echo`.

| Étape | Commande | Resp. | Type |
|---|---|---|---|
| Téléchargement | `scripts/download_data.sh` | M | batch |
| Bronze batch | `spark/bronze/ingest_batch.py` | M | batch |
| Silver batch + GE | `spark/silver/build_silver.py --mode batch` | M | batch |
| Contrôles GE seuls | `quality/run_checks.py --layer silver` | M | batch |
| Réconciliation Gold | `spark/gold/reconcile.py` | M | batch |
| Compactage des fichiers du streaming | `spark/silver/compact.py` | M | batch (maintenance, facultatif) |
| Entraînement modèle 1 | `ml/training/train_regression.py` | H | batch |
| Entraînement modèle 2 | `ml/training/train_classifier.py` | H | batch |
| Monitoring horaire | `ml/monitoring/compute_monitoring.py` | H | batch |
| Scoring batch | `ml/scoring/score_batch.py` | H | batch |
| Cube | `spark/gold/build_cube.py` | H | batch |
| Publication | `scripts/publish_serving.py` | S | batch |
| Bronze streaming | `spark/bronze/ingest_stream.py` | M | **continu** (service Docker) |
| Silver streaming | `spark/silver/build_silver.py --mode stream` | M | **continu** |
| Scoring streaming | `ml/scoring/score_stream.py` | H | **continu** |
| Rejeu 2025 | `ingestion/replay/replay.py` | M | **continu** |

### 2.5 Schéma `serving` (PostgreSQL, produit par S)
Copies de `gold.monitoring_hourly` et `gold.model_versions`, plus des vues pour les dashboards qui **masquent les cellules de moins de 10 trajets**. Superset et Grafana ne lisent que `serving`.

---

## 3. Calendrier et rendez-vous d'intégration

| Date | Rendez-vous | Ce qui doit être prêt | Si ce n'est pas prêt |
|---|---|---|---|
| **dim. 06/12 soir** | R0 — Contrat | §2 relu, `contracts.py` poussé | il est validé tel quel le 07/12 midi |
| **mar. 08/12 soir** | R1 — Échantillon | `lakehouse/sample/silver_trips` (1 semaine d'oct. 2024) | H continue sur les Parquet bruts |
| **mer. 09/12 soir** | R2 — Silver réel | `silver.trips` réel, batch + stream | H continue sur l'échantillon |
| **jeu. 10/12 soir** | R3 — Gold réel | `gold.predictions`, `gold.monitoring_hourly` réels | S continue sur ses tables de test |
| **ven. 11/12 soir** | R4 — Chaîne complète | test depuis un clone propre (T3.1) | on liste les bugs, chacune corrige son bloc le 12/12 |
| **sam. 12/12 18h** | R5 — Écrits | sections du rapport + slides de chacune | réattribution |
| **dim. 13/12** | R6 — Livraison | répétition de la démo, envoi | — |

Chaque rendez-vous = 15 min (appel ou message), noté dans le Journal.

---

## 4. Conventions de travail

### Statuts
`⬜ à faire` · `🔄 en cours` · `✅ fait` · `⛔ bloqué` · `↪️ réattribué`

### Git
- Branche par tâche : `<prenom>/<ID>-<sujet>` (ex. `manal/T1.3-debezium`).
- Message de commit qui commence par l'ID : `T1.3: connecteur Debezium trips_2025`.
- Pas de pull request (D-08) : quand la tâche est prête, on la fusionne dans `main` en local (`git merge`) puis on pousse. Force push et suppression de `main` interdits (ruleset GitHub).
- Un changement de `spark/common/contracts.py` est validé par les consommatrices concernées (message ou appel) **avant** le push.
- Chacune ne modifie que les dossiers de son bloc. Si tu dois toucher au bloc d'une autre, tu la préviens et tu attends son accord avant de pousser.
- Jamais de données, de `.env` ni de sel dans Git.

### Dossiers par bloc
- **M :** `docker/compose.core.yml`, `scripts/download_data.sh`, `ingestion/`, `spark/common/`, `spark/bronze/`, `spark/silver/`, `spark/gold/reconcile.py`, `quality/`
- **H :** `ml/`, `spark/gold/build_cube.py`
- **S :** `docker/compose.ops.yml`, `airflow/`, `scripts/publish_serving.py`, `scripts/mock_gold.py`, `dashboards/`, `governance/`

### Comment laisser une trace (obligatoire)
Quand tu commences ou finis une tâche :
1. Mets à jour son **statut** dans le tableau de bord (§5) **et** dans le bloc de la tâche (§6).
2. Remplis la ligne `Trace` du bloc : date, qui, commit, ce qu'il faut savoir.
3. Ajoute une ligne en bas du **Journal** (§11), sans jamais modifier les lignes déjà écrites :
   `- AAAA-MM-JJ · Prénom · ID · statut · commit · note courte`

### Règle de réattribution (validée par le trinôme)
- Une tâche sans trace **48 h après sa date de début** est signalée dans le Journal (`⚠️ relance`).
- Sans réponse **24 h après la relance**, elle est réattribuée (`↪️ réattribué → X`) et c'est noté dans le Journal.
- Le Journal sert de base à la **fiche de contribution individuelle** (livrable n°5).

---

## 5. Tableau de bord

> Colonne **Travaille sur** : ce dont la tâche a besoin pour avancer. On n'y trouve jamais « attendre la tâche d'une autre ».

| ID | Tâche | Resp. | Début | Échéance | Travaille sur | Statut |
|---|---|---|---|---|---|---|
| **Phase 0 — Fondations (06–08/12)** | | | | | | |
| T0.1 | Créer le repo, inviter H et S, protéger `main` | M | 06/12 | 06/12 | — | ✅ |
| T0.2 | Contrat : `spark/common/contracts.py` + §2, relu par H et S | M | 06/12 | 07/12 | — | ✅ |
| T0.3 | Script de téléchargement des données TLC + zones | M | 06/12 | 07/12 | — | ✅ |
| T0.4 | Figer les versions de la stack (D-01) | M | 07/12 | 07/12 | — | ✅ |
| T0.5 | `docker/compose.core.yml` : Postgres, Kafka, Kafka Connect + Debezium, Spark + Delta | M | 07/12 | 08/12 | D-01 | ✅ |
| T0.6 | Exploration des données 2024 + choix des features (D-05) | H | 07/12 | 08/12 | Parquet bruts | ✅ |
| T0.7 | `docker/compose.ops.yml` : Airflow, MLflow, Superset, Grafana | S | 07/12 | 08/12 | D-01 | ✅ |
| T0.8 | Générateur de tables de test `gold.*` à partir du contrat | S | 07/12 | 08/12 | contrat | ✅ |
| **Phase 1 — Chacune dans son bloc (07–09/12)** | | | | | | |
| T1.1 | Module partagé `spark/common` (nettoyage, `duration_min`, `trip_id`, contrôle de schéma) | M | 07/12 | 08/12 | contrat | ✅ |
| T1.2 | Échantillon `sample/silver_trips` (1 semaine d'oct. 2024) | M | 08/12 | 08/12 | T1.1 (son bloc) | ✅ |
| T1.3 | Rejeu 2025 → PostgreSQL + connecteur Debezium → Kafka | M | 08/12 | 09/12 | compose.core | ✅ |
| T1.4 | Bronze batch + Bronze streaming | M | 08/12 | 09/12 | son bloc | ✅ |
| T1.5 | Suite Great Expectations à l'entrée de Silver + quarantaine | M | 08/12 | 09/12 | son bloc | ✅ |
| T1.6 | Silver batch + streaming (typage, dédup, GE) | M | 09/12 | 09/12 | son bloc | ✅ |
| T1.7 | Baseline + modèle 1 (régression) + MLflow local | H | 08/12 | 09/12 | Parquet bruts → échantillon | ✅ |
| T1.8 | Scoring + MAE/PSI en batch, écrits au format du contrat | H | 09/12 | 09/12 | échantillon | ✅ |
| T1.9 | DAG Airflow avec tous les points d'entrée du §2.4 (`echo` si absents) | S | 08/12 | 09/12 | contrat | ✅ |
| T1.10 | Publication `gold.*` → `serving.*` + vues avec masquage < 10 | S | 08/12 | 09/12 | tables de test | ✅ |
| T1.11 | Catalogue v1 généré à partir du contrat (D-04) | S | 08/12 | 09/12 | contrat | ✅ |
| **Phase 2 — Branchement sur le réel et compléments (09–11/12)** | | | | | | |
| T2.1 | Réconciliation Gold : `MERGE` + test d'idempotence | M | 09/12 | 10/12 | son bloc | ✅ |
| T2.2 | Robustesse streaming : redémarrage, checkpoints, taux de rejet GE | M | 10/12 | 10/12 | son bloc | ✅ |
| T2.3 | Modèle 1 réentraîné sur Silver réel → registre MLflow | H | 10/12 | 10/12 | Silver réel (sinon échantillon) | ✅ |
| T2.4 | Scoring streaming → `gold.predictions` | H | 10/12 | 10/12 | Silver réel (sinon échantillon) | ✅ |
| T2.5 | Monitoring horaire réel → `gold.monitoring_hourly`, `gold.model_versions` | H | 10/12 | 10/12 | son bloc | ✅ |
| T2.6 | Modèle 2 (classification) + gestion du déséquilibre (D-03) | H | 10/12 | 11/12 | son bloc | ✅ |
| T2.7 | Cube Spark SQL + 3–4 requêtes d'exemple | H | 11/12 | 11/12 | son bloc | ✅ |
| T2.8 | Dashboard Superset (4 KPI → décisions) | S | 09/12 | 11/12 | tables de test → réel | ✅ |
| T2.9 | Grafana temps réel (lag Kafka, débit, MAE glissante, alerte) | S | 09/12 | 11/12 | tables de test → réel | ✅ |
| T2.10 | Sécurité : rôles Postgres/Superset/Grafana, `.env`, sel | S | 09/12 | 10/12 | son bloc | ✅ |
| T2.11 | DAG complet sur les vrais scripts, run vert | S | 10/12 | 11/12 | scripts disponibles | ✅ |
| **Phase 3 — Intégration (11/12)** | | | | | | |
| T3.1 | Test bout en bout depuis un clone propre (R4) | M | 11/12 | 11/12 | tout | ✅ |
| T3.2 | Catalogue complet + lignage + `governance/rgpd.md` | S | 11/12 | 11/12 | son bloc | ✅ |
| T3.3 | Seuil métier (D-06) + scénario de démo (semaine du 05/01/2025) | H | 11/12 | 12/12 | son bloc | ✅ |
| **Phase 4 — Livrables (11–13/12)** | | | | | | |
| T4.1 | Schéma d'architecture | M | 11/12 | 12/12 | — | ✅ |
| T4.2 | Rapport : sections 1–3 et 8 + assemblage final | M | 11/12 | 13/12 | — | ✅ |
| T4.3 | Rapport : sections 4–5 | H | 11/12 | 12/12 | — | ✅ |
| T4.4 | Rapport : sections 6–7 | S | 11/12 | 12/12 | — | ✅ |
| T4.5 | Slides : chacune ses diapos avant R5, assemblage | H | 12/12 | 13/12 | — | ✅ |
| T4.6 | README final (lancement, données, démo) | M | 12/12 | 13/12 | — | ✅ |
| T4.7 | Fiche de contribution individuelle (à partir du Journal) | M | 13/12 | 13/12 | Journal | ✅ |

---

## 6. Détail des tâches

> Format : **Quoi** · **Fini quand** (critère vérifiable) · **Trace**.

### Phase 0 — Fondations

#### T0.1 — Repo — M — ✅
- **Quoi :** créer le repo GitHub, pousser ce squelette, inviter H et S, protéger `main` (force push et suppression interdits ; pas de PR, cf. D-08).
- **Fini quand :** H et S ont accès et ont cloné.
- **Trace :** 2026-12-06 · Manal · ✅ · commit `5f04153` (squelette + tasks.md) poussé sur `main` · H et S invitées · dépôt rendu public pour activer la protection · ruleset sur `main` (force push et suppression interdits ; exigence de PR retirée, D-08). Numéros de tâche corrigés dans `.env.example` et le README sur la branche `manal/T0.2-contrat`.

#### T0.2 — Contrat — M — ✅
- **Quoi :** traduire le §2 en code dans `spark/common/contracts.py` : un `StructType` par table, les chemins, et une fonction `check_schema(df, table)` qui lève une erreur claire si le schéma ne correspond pas. H et S relisent la branche `manal/T0.2-contrat` sur GitHub.
- **Fini quand :** branche fusionnée dans `main` avec l'accord de H et S (ou validée d'office le 07/12 à midi, cf. R0).
- **Questions (résolues le 06/12 : H et S ont validé les 6 propositions telles quelles, reportées au §2) :**
  1. `gold.model_versions` (H) : nullabilité non précisée. Proposition : `mae_test`, `rmse_test`, `f1_test`, `pr_auc_test` nullables, le reste non nul.
  2. `dim.zones` : nullabilité non précisée. Proposition : `zone_id` non nul, `borough`, `zone`, `service_zone` nullables (« Unknown » / « N/A » pour 264–265).
  3. `dim.zones` : chemin non précisé (`dim` n'est pas une couche). Proposition : `lakehouse/dim/zones` ; autre option : `lakehouse/silver/zones`.
  4. `trip_id` (§2.1) : pas de séparateur, `vendor_id` nullable (`concat` avec null → null), format des timestamps non fixé. Proposition : `concat_ws("|", ...)`, `coalesce(vendor_id, "")`, timestamps `yyyy-MM-dd HH:mm:ss` (impact T1.1).
  5. `timestamp` : les Parquet TLC sont lus en `timestamp_ntz`. Proposition : le contrat impose `TimestampType`, cast en Silver ; à écrire au §2.1.
  6. `gold.monitoring_hourly.alert` (H) : non nul alors que `mae` peut être null. Proposition : `alert = false` si `mae` est null.
- **Trace :** 2026-12-06 · Manal · 🔄 en relecture par H et S · branche `manal/T0.2-contrat`, commit `T0.2: contrat des tables` · `spark/common/contracts.py` (6 schémas, chemins, `check_schema` avec option `check_nulls`) + `spark/common/test_contracts.py` (11 tests verts, Python 3.11, pyspark 3.5.10, Java 17 et 21). 6 questions ouvertes ci-dessus.
  2026-12-06 · Manal · ✅ · branche `manal/T0.2-validation`, commit `T0.2: contrat validé par H et S` · H et S ont validé les 6 propositions : reportées au §2 (type `timestamp` et formule du `trip_id` au §2.1, tableau `dim.zones` avec chemin, nullabilité de `gold.model_versions`, `alert = false` si `mae` est null). `contracts.py` : commentaires « question ouverte » retirés, constantes `TRIP_ID_SEPARATOR` et `TRIP_ID_TS_FORMAT` ajoutées pour T1.1 ; aucun schéma modifié, 11 tests verts.

#### T0.3 — Téléchargement des données — M — ✅
- **Quoi :** `scripts/download_data.sh` récupère `yellow_tripdata_2024-10/11/12` et `2025-01/02` (Parquet) + `taxi_zone_lookup.csv` dans `data/raw/`. Si un fichier est inaccessible : générateur reproductible (avec l'accord du prof).
- **Fini quand :** le script est idempotent et `data/` est ignoré par Git.
- **Trace :** 2026-12-06 · Manal · ✅ · branche `manal/T0.3-telechargement`, commit `T0.3: script de téléchargement des données` · 6 fichiers depuis le CDN officiel TLC (~306 Mo, ~2 min 20) ; 2e lancement : rien retéléchargé (~4 s) ; `--force` pour tout retélécharger ; écriture en `.part` puis renommage, contrôle `PAR1` des Parquet et des 265 zones du CSV, sha256 affichés. Générateur de secours inutile (tous les fichiers accessibles). `.gitattributes` ajouté (`*.sh` en LF pour les conteneurs Linux). À savoir : le conteneur Airflow (S) doit avoir `bash` et `curl` ; test en conteneur Linux à refaire en T0.5 ; les Parquet 2025 ont une colonne en plus (`cbd_congestion_fee`), à gérer en Bronze (T1.4).

#### T0.4 — Versions figées — M — ✅
- **Quoi :** remplir D-01 (§8). H et S utilisent les mêmes versions dans leurs fichiers.
- **Fini quand :** D-01 rempli, aucune image `latest`.
- **Trace :** 2026-12-06 · Manal · ✅ · branche `manal/T0.4-versions`, commit `T0.4: versions figées de la stack` · D-01 rempli (tableau « Versions figées », §8) + `requirements.txt` à la racine. Chaque tag d'image et chaque jar vérifiés sur Docker Hub, quay.io, ghcr.io et Maven Central. Environnement Python testé : résolution sans conflit (numpy 2.4.6, pandas 2.3.3, pyarrow 19.0.1), écriture/lecture Delta, GBT MLlib + `toPandas`, validation GX d'un DataFrame Spark, 11 tests de T0.2 verts. À savoir : MLflow figé en 2.22.4 car 2.22.5 n'a pas d'image Docker ; Debezium pris sur quay.io (Docker Hub arrêté à 2.7.3) ; l'image Spark est sans doute en Python 3.10 (Ubuntu 22.04), à vérifier en T0.5 ; derrière un antivirus/proxy qui intercepte le HTTPS, Java ne peut pas télécharger les jars Maven : lancer avec `SPARK_SUBMIT_OPTS="-Djavax.net.ssl.trustStoreType=Windows-ROOT"` (Windows).

#### T0.5 — Compose socle — M — ✅
- **Quoi :** `docker/compose.core.yml` avec PostgreSQL (`wal_level=logical`), Kafka (KRaft), Kafka Connect avec le plugin Debezium, Spark (+ jars Delta et Kafka), volume `lakehouse/`, réseau Docker nommé `modelwatch` (partagé avec `compose.ops.yml`).
- **Fini quand :** `docker compose -f docker/compose.core.yml up -d` démarre et un `spark-submit` de test écrit puis relit une table Delta.
- **Trace :** 2026-12-06 · Manal · ✅ · branche `manal/T0.5-compose`, commit `T0.5: compose socle` · projet compose `modelwatch-core` : `postgres`, `kafka`, `connect`, `spark-master` + 1 `spark-worker` (2 cœurs, 2 Go, réglables par `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY`). Image `modelwatch/spark:3.5.10` construite par `docker/spark/Dockerfile` : jars Delta/Kafka/JDBC vérifiés par sha256, `delta-spark`, GX et MLflow (D-01), `spark-defaults.conf` (cluster, Delta, fuseau `America/New_York`). Le repo est monté dans `/opt/modelwatch` (master et worker), `PYTHONPATH=/opt/modelwatch`, `LAKEHOUSE_ROOT=/opt/modelwatch/lakehouse`. Tests : `docker/spark/smoke_delta.py` écrit puis relit une table Delta sur le cluster (2 lancements, versions 0 → 1, contenu identique, exécuteurs sur le worker) ; `wal_level=logical` ; message produit/consommé sur Kafka ; plugin `PostgresConnector 2.7.4.Final` chargé ; un 2e projet compose rejoint le réseau `modelwatch` et joint `kafka`, `postgres`, `spark-master`. Ports hôte : PostgreSQL **5433**, Kafka 29092, Connect 8083, Spark UI 8090 (master) / 8091 (worker) / 4040 (application). À savoir : `.env` obligatoire (`POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`) ; image Spark lourde (~3 Go, à cause de MLflow et GX) ; **pour S (T1.9)** : lancer un job = `docker exec modelwatch-core-spark-master-1 spark-submit <script>` (socket Docker à monter dans Airflow), Spark n'est pas à installer dans Airflow (Python 3.11 ≠ 3.10) ; `compose.ops.yml` doit déclarer `networks: default: name: modelwatch`.

#### T0.6 — Exploration et features — H — ✅
- **Quoi :** notebook ou script dans `ml/training/` sur un échantillon des Parquet 2024 : distribution des durées, valeurs aberrantes, choix des features (connues au départ du trajet uniquement), règles de nettoyage proposées pour Silver.
- **Fini quand :** features et règles écrites dans D-05. M reprend les règles de nettoyage dans GE.
- **Trace :** 2026-12-06 · Hajar · 🔄 · branche `hajar/T0.6-exploration` · environnement installé (venv : 32 tests verts ; `.env` ; données téléchargées) ; script `ml/training/explore_2024.py` sur les Parquet oct.–déc. 2024.
  2026-12-06 · Hajar · ✅ · branche `hajar/T0.6-exploration`, commit `T0.6: exploration 2024 et features (D-05)` · `ml/training/explore_2024.py` (réutilise `spark/common/cleaning.py`) sur les 11 148 511 lignes d'oct.–déc. 2024 ; résultats dans `ml/training/exploration_2024.md` ; D-05 rempli. Chiffres clés : 97,18 % de lignes valides ; durée médiane 13,9 min (p99 73 min) ; la paire de zones porte l'essentiel du signal (MAE déc. : 10,01 constante → 5,66 paire → 5,19 paire × heure) ; 97,6 % des trajets de déc. ont une paire avec au moins 30 trajets d'entraînement. **Pour M (T1.5)** : `montant_negatif` confirmée ; 2 règles proposées, `vitesse_aberrante` et `trajet_immobile` (D-05) ; `passenger_count` null pour 10 % des lignes (mêmes lignes que `RatecodeID` null), à ne pas rejeter.

#### T0.7 — Compose ops — S — ✅
- **Quoi :** `docker/compose.ops.yml` : Airflow, MLflow (backend PostgreSQL, artefacts sur volume), Superset, Grafana, sur le réseau `modelwatch`. Ce fichier doit pouvoir démarrer **seul** (avec son propre Postgres de métadonnées si besoin) pour que S ne dépende pas de T0.5.
- **Fini quand :** les quatre interfaces s'ouvrent, et leurs URL sont notées dans le README (mots de passe dans `.env`).
- **Trace :** 2026-12-07 · Salma · 🔄 · branche `salma/T0.7-compose-ops` · projet compose `modelwatch-ops`, réseau `modelwatch` : `ops-postgres` (16.16, propre au compose, bases `airflow`, `mlflow`, `superset` créées au 1er démarrage par `docker/ops/postgres/init-databases.sh`, + `modelwatch`), `mlflow` (2.22.4 + psycopg2, runs/registre dans PostgreSQL, artefacts sur le volume `mlartifacts` servis par `--serve-artifacts`), Airflow 2.11.2 (`airflow-init` puis `webserver` + `scheduler`, LocalExecutor, exemples désactivés, socket Docker monté pour `docker exec` dans `spark-master`, repo monté dans `/opt/modelwatch`), Superset 4.1.4 (+ psycopg2, `superset-init` puis `superset`, `docker/ops/superset/superset_config.py`), Grafana 12.4.16. Secrets uniquement dans `.env` : URL des bases construites par `docker/ops/db_url.py` (mot de passe encodé), `AIRFLOW_SECRET_KEY` ajouté à `.env.example`. Ports hôte : Airflow 8080, MLflow **5050** (5000 = AirPlay sur macOS), Superset 8088, Grafana 3000, PostgreSQL ops 5434. URL et comptes dans le README. `docker compose config` OK ; reste à vérifier : les 4 interfaces s'ouvrent. À savoir : pour H, `MLFLOW_TRACKING_URI=http://mlflow:5000` depuis les conteneurs Spark (les runs de `mlruns/` local ne sont pas repris automatiquement) ; ajout de `psycopg2-binary==2.9.10` dans les images MLflow et Superset (D-01) ; sous Linux, `AIRFLOW_UID` et `DOCKER_GID` (README).

#### T0.8 — Tables de test — S — ✅
- **Quoi :** `scripts/mock_gold.py` génère `gold.predictions`, `gold.monitoring_hourly` et `gold.model_versions` **à partir des schémas de `contracts.py`**, avec des valeurs réalistes (une hausse de MAE et de PSI après le 05/01/2025 pour tester les alertes).
- **Fini quand :** les tables de test passent `check_schema`.
- **Trace :** 2026-12-07 · Salma · 🔄 · branche `salma/T0.8-mock-gold` · `scripts/mock_gold.py` → `lakehouse/mock/gold_predictions`, `gold_monitoring_hourly`, `gold_model_versions` (jamais `lakehouse/gold/`). Colonnes et types pris dans `contracts.py`, chaque table relue puis `check_schema(..., check_nulls=True)`. Période 01/12/2024–28/02/2025, 20 zones (Manhattan + JFK, LaGuardia). `gold.monitoring_hourly` agrégée depuis les prédictions (comme `compute_monitoring.py`, + zone 0) ; PSI et `risk_score` simulés ; `alert` = MAE > 5,98 (seuil provisoire de H), `false` si MAE null. Versions : `duration_gbt-v1` production, `duration_gbt-v2` candidate (scorée à partir du 20/01/2025), `duration_rf-v1` retired, `degradation_lr-v1` production. Aléa = hachage de clés fixes : relancer donne exactement les mêmes tables (vérifié). Résultat : 1 045 462 prédictions, 65 482 lignes de monitoring, 4 versions ; zone 0 de v1 : MAE 4,49 / PSI 0,05 avant le 05/01, MAE 6,70 / PSI 0,35 après (1 223 h en alerte sur 1 320) ; v2 : MAE 4,27 ; 19 616 cases zone × heure à moins de 10 trajets (test du masquage T1.10) ; durées inconnues sur les 3 dernières heures (coverage < 1). Testé en Parquet (même code) ; reste à lancer en Delta dans le conteneur Spark. À savoir : volontairement, la MAE monte après le 05/01 pour tester les alertes, alors que H constate le contraire sur les vraies données (§10). 2026-12-23 · Salma · ✅ · `mock_gold.py` lancé en Delta dans le conteneur Spark : 3 tables écrites dans `lakehouse/mock/`, `check_schema` OK (1 045 462 prédictions, 65 482 lignes de monitoring, 4 versions).

### Phase 1 — Chacune dans son bloc

#### T1.1 — Module partagé — M — ✅
- **Quoi :** `spark/common/` : nettoyage, calcul de `duration_min`, `trip_id`, création de la `SparkSession` (fuseau, Delta). Utilisé **par le batch et le streaming** : c'est notre réponse à la limite Lambda « logique dupliquée ».
- **Fini quand :** les deux chemins importent le même module, avec un test unitaire sur un petit DataFrame.
- **Trace :** 2026-12-06 · Manal · ✅ · branche `manal/T1.1-common`, commit `T1.1: module partagé spark/common` · `session.py` (`get_spark(app, delta="image"|"pip"|"off")`, `require_timezone`), `salt.py` (`get_salt`, `TRIP_ID_SALT` ≥ 32 caractères), `cleaning.py` (`standardize` NTZ → timestamp et int64 → int, `add_duration`, 8 règles nommées dans `validation_rules`, `split_valid` avec `_reject_reason`, `trip_id_column` selon §2.1, point d'entrée unique `to_silver(bronze, sel, période)` → (Silver au format du contrat, rejets pour la quarantaine)) ; `BATCH_PERIOD` 01/10–31/12/2024, `STREAM_PERIOD` 01/01–28/02/2025. 31 tests verts (dont `trip_id` recalculé avec `hashlib` pour verrouiller la formule). `compose.core.yml` : `.env` passé aux conteneurs Spark (sel). **Branchement batch et streaming vérifié en T1.6** (les jobs n'existent pas encore). Sur les données réelles d'oct. 2024, sur le cluster : 3 833 771 lignes → 3 731 728 en Silver, 102 043 rejets (2,66 %) : `montant_negatif` 1,60 %, `duree_hors_1_180` 1,03 %, `depart_apres_arrivee` 0,03 %, `date_hors_periode` 13 lignes. **Règle `montant_negatif` ajoutée** (à confirmer par H dans D-05) : les doublons de clé TLC sont des paires trajet + annulation (même trajet à +x $ et −x $, `payment_type` 4) ; avec la règle, les `trip_id` en double passent de 54 703 à 7 012, à dédupliquer en T1.6. À savoir : le fichier d'octobre contient des trajets jusqu'au 14/11 (doublons possibles avec novembre → dédup T1.6) ; un trajet qui traverse le passage à l'heure d'hiver (03/11/2024, 1 h–2 h) a une durée faussée d'une heure (heure locale TLC) ; T1.4 streaming : Debezium envoie les `timestamp without time zone` en microsecondes « comme si UTC », à convertir en `TIMESTAMP_NTZ` (heure locale) avant `to_silver`.

#### T1.2 — Échantillon Silver — M — ✅
- **Quoi :** 1 semaine d'octobre 2024 passée par `spark/common` → `lakehouse/sample/silver_trips`, au format exact du contrat. Prévenir H dans le Journal.
- **Fini quand :** l'échantillon passe `check_schema("silver.trips")`.
- **Trace :** 2026-12-06 · Manal · ✅ · branche `manal/T1.2-echantillon`, commit `T1.2: échantillon Silver` · `spark/silver/build_sample.py` (semaine du lun. 07/10 au dim. 13/10/2024, réglable par `--start` / `--days`) : Parquet → `to_silver` → `deduplicate` (nouveau dans `spark/common/cleaning.py`, une ligne par `trip_id`, choix déterministe, réutilisé en T1.6) → Delta partitionné par `pickup_date`, mode overwrite. Résultat : 865 486 trajets dans la semaine → **842 674 dans l'échantillon**, 22 811 rejets (2,64 % : `montant_negatif` 13 662, `duree_hors_1_180` 8 927, `depart_apres_arrivee` 222), 1 doublon retiré ; `check_schema("silver.trips", check_nulls=True)` passe après relecture ; 2 lancements → résultat identique ; lu aussi depuis un venv local (`get_spark(delta="pip")`). 32 tests verts dans `spark/common`. Limite : pas encore de Bronze, donc `_ingestion_ts` = heure de création de l'échantillon.
  **Procédure pour H (option a, elle génère l'échantillon elle-même, avec son propre sel) :** `git pull` sur `main` → `bash scripts/download_data.sh` → copier `.env.example` en `.env` et remplir `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, `TRIP_ID_SALT` (64 caractères hexadécimaux aléatoires) → `docker compose -f docker/compose.core.yml up -d --build` → `docker compose -f docker/compose.core.yml exec spark-master spark-submit spark/silver/build_sample.py`. Lecture : `spark.read.format("delta").load(sample_path("silver.trips"))` avec `get_spark(app)` dans le conteneur, ou `get_spark(app, delta="pip")` dans un venv (`requirements.txt`) ; sous Windows derrière un antivirus qui intercepte le HTTPS, définir `SPARK_SUBMIT_OPTS=-Djavax.net.ssl.trustStoreType=Windows-ROOT`. **Secours (option b) :** M supprime `lakehouse/sample/silver_trips`, relance le script une fois (une seule version Delta, ~66 Mo au lieu de 132 Mo), compresse le dossier et l'envoie hors de Git ; H le décompresse dans `lakehouse/sample/silver_trips`.

#### T1.3 — Rejeu + Debezium — M — ✅
- **Quoi :** `ingestion/replay/replay.py` lit les Parquet 2025, trie par heure d'arrivée (un trajet est enregistré quand il se termine, décidé le 13/12), insère dans `trips_2025` à un rythme accéléré (facteur, taux d'échantillonnage et date de départ réglables, D-02). Config Debezium dans `ingestion/connectors/`, enregistrée via l'API REST de Kafka Connect.
- **Fini quand :** les insertions arrivent dans le topic, et le rejeu peut s'arrêter et repartir sans doublons.
- **Trace :** 13/12 · Manal · `manal/T1.3-rejeu` · lancement : `docker compose -f docker/compose.core.yml --profile streaming up -d --build` (db-init crée `trips_2025`, connect-register fait un `PUT` du connecteur, puis le rejeu). Topic **`modelwatch.public.trips_2025`**, messages JSON Debezium sans schéma (`op`, `after`, …), clé `{"replay_id": …}` ; horodatages en microsecondes « comme si UTC » = heure locale NY (à convertir en Bronze, T1.4). Échantillon 15 % = **1 057 916 trajets** (521 285 janv. + 536 631 fév.), `replay_id` = aaaamm·10⁸ + rang dans le Parquet. Testé : arrêt en cours (`docker stop`, code 0) puis reprise → 1 057 916 lignes = 1 057 916 `replay_id` distincts ; relance après la fin → 0 insertion. Horaires aberrants insérés en début/fin de rejeu sans modification (rejetés en Silver). Mot de passe du connecteur via `${env:…}`, jamais dans le JSON.

#### T1.4 — Bronze — M — ✅
- **Quoi :** batch : Parquet 2024 → `bronze.trips` ; streaming : Kafka → `bronze.trips` avec checkpoint. Sans perte, avec `_ingestion_ts` et `_source`.
- **Fini quand :** nombre de lignes de Bronze batch = celui des fichiers ; le streaming survit à un redémarrage.
- **Trace :** 13/12 · Manal · `manal/T1.4-bronze` · `lakehouse/bronze/trips` (Delta), interne au bloc M (hors contrat), schéma et conversions partagés dans `spark/common/bronze.py` : 20 colonnes TLC aux noms d'origine (horodatages `TIMESTAMP_NTZ`, `cbd_congestion_fee` nulle en 2024) + `_source`, `_ingestion_ts` + lignage `_source_file` / `_op` / `_replay_id` / `_kafka_offset` ; partitionnée par `_source`. **Batch** (`spark-submit spark/bronze/ingest_batch.py`, ~2 min 20) : **11 148 511 lignes** = métadonnées des 3 Parquet, mois par mois ; relance → même total (replaceWhere sur la partition batch). **Streaming** (service `bronze-stream`, profil `streaming`, `local[1]` pour laisser le cluster au batch) : microsecondes Debezium → heure locale NY sans décalage ; tous les événements gardés (`c`, `r` du snapshot, …), le tri se fera en Silver. Testé : arrêt/redémarrage pendant le rejeu → 26 696 lignes = 26 696 offsets distincts = 26 696 messages ; batch relancé pendant le streaming → aucun conflit Delta, 70 722 = 70 722. Tests : `spark/common/test_bronze.py` (4), 38 tests au total. À savoir : la RAM est juste avec tout le profil `streaming` + un job batch (rejeu ~1 Go, bronze-stream ~1 Go).

#### T1.5 — Great Expectations — M — ✅
- **Quoi :** suite dans `quality/great_expectations/`, appliquée à l'entrée de Silver. Règles : durée entre 1 et 180 min, distance ≥ 0, zones dans 1..265, pickup < dropoff, dates dans la période, colonnes obligatoires non nulles (+ règles de D-05). Rejets → `silver.quarantine`.
- **Fini quand :** rapport GE (Data Docs) généré, taux de rejet noté dans la Trace.
- **Trace :** 13/12 · Manal · `manal/T1.5-great-expectations` · Règles D-05 de H ajoutées à `validation_rules` (`vitesse_aberrante` > 80 mph, `trajet_immobile` > 60 min et < 1 mph), 10 règles au total. Suite GE (`quality/great_expectations/suite.py`) : une expectation native par règle (nom de la règle dans `meta.regle`, description en français), seuils importés de `cleaning.py`, jamais recopiés ; un test vérifie que chaque règle a son expectation et que GE signale la même règle que la quarantaine. **`quality/run_checks.py`** : `--layer bronze` informatif, `--layer silver` **bloquant** (code 1 si une ligne échoue, + `trip_id` unique) ; Data Docs dans `lakehouse/quality/gx/uncommitted/data_docs/local_site/index.html` (hors Git) ; statistiques d'usage GX coupées. **Taux de rejet, Bronze batch 2024 (11 148 511 lignes) : 318 921 lignes en quarantaine = 2,86 %** — `montant_negatif` 192 485 (1,73 %), `duree_hors_1_180` 117 566 (1,05 %), `depart_apres_arrivee` 4 065, `trajet_immobile` 3 852, `vitesse_aberrante` 929 (mêmes chiffres que H dans D-05), `date_hors_periode` 24 ; 4 min pour toute la suite. Contrôle bloquant testé : échantillon de T1.2 (construit avant les 2 règles) → code 1 (65 + 303 lignes) ; échantillon reconstruit (842 306 lignes) → code 0. Bug trouvé et corrigé : GE lisait une borne `datetime` en UTC (31 308 faux rejets le 31/12 après 19 h) → contrôle sur `pickup_date`. Quarantaine : `spark/common/quarantine.py` (`lakehouse/silver/quarantine`, hors contrat, partitionnée par `_source`), alimentée par `build_silver.py` en T1.6. Tests : 17 nouveaux (`quality/`, `test_quarantine.py`, 2 cas de règles).

#### T1.6 — Silver — M — ✅
- **Quoi :** `silver.trips` typée, dédupliquée sur `trip_id`, contrôlée par GE, pour les deux chemins. Annoncer R2 dans le Journal.
- **Fini quand :** Silver alimentée en batch et en streaming, sans doublon, et `check_schema` passe.
- **Trace :** 13/12 · Manal · `manal/T1.6-silver` · `spark/silver/build_silver.py`, les deux modes passent par `to_silver`. **Batch** (`--mode batch`, ~25 min) : Bronze 11 148 511 → **`silver.trips` 10 822 569 lignes 2024**, quarantaine 318 921 (2,86 %), 7 021 doublons retirés ; **suite GE `silver` passée avant l'écriture (17 expectations OK, bloquante)** ; écriture `replaceWhere` sur les dates 2024, un fichier par jour (92) ; relu avec `check_schema(..., check_nulls=True)`. **Stream** (service `silver-stream`, profil `streaming`, `local[1]`) : flux Delta sur Bronze `_source = stream` (`skipChangeCommits`), événements `c`/`r`, micro-lots `foreachBatch` → **MERGE « insérer si le trip_id est absent »** limité aux dates du lot (aucun doublon, pas de conflit avec le batch) + quarantaine en ajout idempotent (`txnVersion`). Testé : arrêt/redémarrage de `silver-stream` pendant le rejeu → topic 111 981 = Bronze stream 111 981 = Silver 107 718 + quarantaine 4 263 ; **`trip_id` unique sur toute la table (10 930 287 lignes)** ; `run_checks --layer silver --source stream` OK. Rejets 2025 : 3,8 % (`montant_negatif` 2,6 %, plus fréquent qu'en 2024 : à suivre en T2.2). Service `score-stream` (H, T2.4) ajouté dans un profil à part `scoring` (demande MLflow de S + un modèle `production`), pas testé ici (pas de registre sur ce poste). À savoir : un `replaceWhere` du batch réécrit des fichiers de `silver.trips` → un lecteur en flux de Silver doit avoir `skipChangeCommits` (H prévenue). Petits fichiers en stream (un par jour et par micro-lot) : `OPTIMIZE` à prévoir (T2.2).

#### T1.7 — Baseline + modèle 1 — H — ✅
- **Quoi :** baseline = durée médiane par paire de zones ; GBT ou RF ; split temporel (ex. oct.–nov. train, 1re moitié de déc. validation, 2e moitié test) ; suivi MLflow via `MLFLOW_TRACKING_URI` (local d'abord). Démarrer sur les Parquet bruts, puis passer sur l'échantillon dès R1.
- **Fini quand :** le modèle bat la baseline sur le test, et le run est visible dans MLflow.
- **Trace :** 2026-12-06 · Hajar · 🔄 · branche `hajar/T1.7-modele1` · `ml/training/features.py` (features D-05, communes entraînement/scoring) + `ml/training/train_regression.py` ; test rapide sur l'échantillon OK.
  2026-12-06 · Hajar · ✅ · branche `hajar/T1.7-modele1`, commit `T1.7: baseline et modèle 1 GBT` · `train_regression.py --source auto|silver|sample|raw` (auto = silver.trips si elle existe, sinon l'échantillon) ; découpage temporel par jours 70/15/15 ; agrégats de features appris sur le train seulement et sauvegardés avec le modèle (artefact `feature_stats/`) ; GBT MLlib, grille de 2 configurations choisie sur la validation ; enregistré dans le registre `duration_gbt` seulement s'il bat la baseline. **Parquet bruts oct.–déc. 2024** (train 01/10–03/12, validation → 17/12, test → 31/12 ; GBT sur 20 % du train, 1,5 M lignes ; `local[6]`, 2,5 Go, 40 min) : baseline MAE test 5,39 min → **GBT MAE 4,60 min, RMSE 7,26 (−14,7 %)**, profondeur 8 → **`duration_gbt-v1`** (run `a2f33877c5ea456285c418786a7e86e9`). **Échantillon** (train 07–11/10, validation 12/10, test 13/10) : baseline 6,05 → GBT 5,37 (−11,3 %), non enregistré. Features les plus utiles : médiane paire × tranche horaire (0,59), heure (0,10), nombre de trajets de la paire (0,06). MLflow local : `mlruns/` (ignoré par Git), chemins du conteneur (`/opt/modelwatch/mlruns`). À savoir : le worker par défaut (2 cœurs, 2 Go) ne suffit pas pour les 11 M lignes ; avec 4 Go en local, la VM Docker (7,6 Go) a tué le job : lancer les gros volumes en `--master local[6] --driver-memory 2500m`, Kafka et Connect arrêtés. Sur l'échantillon, le week-end n'est jamais vu à l'entraînement (`is_weekend` inutile) : l'évaluation de référence est celle des Parquet bruts.

#### T1.8 — Scoring + monitoring batch — H — ✅
- **Quoi :** sur l'échantillon, produire `gold.predictions` et `gold.monitoring_hourly` (MAE, RMSE, PSI, couverture) en batch, au format du contrat. Le passage au streaming se fait en T2.4.
- **Fini quand :** les deux tables passent `check_schema`.
- **Trace :** 2026-12-06 · Hajar · 🔄 · branche `hajar/T1.8-scoring-monitoring` · `ml/scoring/score_batch.py`, `ml/monitoring/compute_monitoring.py`, `ml/monitoring/psi.py`, modules partagés `ml/data.py` et `ml/registry.py`.
  2026-12-06 · Hajar · ✅ · branche `hajar/T1.8-scoring-monitoring`, commit `T1.8: scoring et monitoring batch` · **`score_batch.py`** : charge `duration_gbt-v1` depuis le registre + agrégats `feature_stats/` du run, prédiction bornée à [1, 180] min, `MERGE` sur (`trip_id`, `model_version`). **`compute_monitoring.py`** : heure × zone × version + zone 0, MAE/RMSE/couverture, **PSI** de la durée réelle contre la référence de la période d'entraînement par zone × tranche de 3 h (déciles, repli zone 0 sous 100 trajets, null sous 30 durées ; artefact `psi_reference/`, créé après coup pour v1 par `ml/monitoring/psi.py`, automatique pour les prochaines versions), `risk_score` null (T2.6), `alert` = MAE > seuil provisoire **mae_test × 1,3 = 5,98 min** (D-06 en T3.3), `MERGE` sur (`window_start`, `pu_zone_id`, `model_version`). Chaque script relit la table écrite : `check_schema(..., check_nulls=True)` + clé unique. **Échantillon** → `lakehouse/sample/gold_predictions` (842 674 lignes, MAE 4,12 min) et `lakehouse/sample/gold_monitoring_hourly` (20 384 lignes ; zone 0 : 168 h, MAE moyenne 3,94, PSI moyen 0,038, max 0,194 ; 3 h en alerte) ; les deux passent `check_schema` ; 2e lancement → mêmes comptes (idempotent) ; erreur → code de sortie 1. Source silver → `lakehouse/gold/...`. À savoir : la semaine de l'échantillon est dans la période d'entraînement de v1 (MAE optimiste, PSI faible : normal) ; **36 % des lignes zone × heure sont en alerte** (cases à 1–2 trajets) : minimum de trajets à prévoir avec D-06 ; worker par défaut (2 Go) juste pour le `MERGE` (un exécuteur perdu une fois, repris par Spark) ; **§2.4 : étape « Scoring batch » `ml/scoring/score_batch.py` proposée à M et S** (avant le monitoring), en attente de validation.

#### T1.9 — DAG squelette — S — ✅
- **Quoi :** `airflow/dags/modelwatch_dag.py` avec une tâche par point d'entrée batch du §2.4, dans l'ordre : téléchargement → Bronze → Silver + GE → réconciliation → entraînement → monitoring → cube → publication. Si un script n'existe pas encore, la tâche fait `echo`.
- **Fini quand :** le DAG s'exécute de bout en bout dans l'UI.
- **Trace :** 2026-12-13 · Salma · 🔄 · branche salma/T1.9-T3.2-plateforme, commit 559182a · `airflow/dags/modelwatch_dag.py` : DAG `modelwatch_batch`, une tâche par point d'entrée batch du §2.4 (téléchargement → Bronze → Silver + GE → contrôle GE bloquant → réconciliation → entraînement 1 et 2 → scoring → monitoring → cube → publication) ; chaque tâche fait `docker exec` dans spark-master via le SDK `docker` du provider (pas de binaire docker dans Airflow) ; script absent → `echo` (aujourd'hui : `spark/gold/reconcile.py`) ; code ≠ 0 → échec ; paramètres `run_download`, `run_training` (false par défaut), `source`, `publish_source` ; 2e DAG `modelwatch_publication`. Testé hors du poste : DAG chargé sans erreur (Airflow 2.11.2) et `dag.test` complet vert avec exécution Spark simulée. Reste : run dans l'UI sur la stack Docker.

#### T1.10 — Publication vers PostgreSQL — S — ✅
- **Quoi :** `scripts/publish_serving.py` copie les tables `gold.*` vers le schéma `serving` + vues avec masquage < 10 trajets. Développé sur les tables de test de T0.8.
- **Fini quand :** les tables `serving.*` se remplissent depuis les tables de test, et la commande est idempotente.
- **Trace :** 2026-12-13 · Salma · 🔄 · commit 559182a · `scripts/publish_serving.py` : `gold.monitoring_hourly`, `gold.model_versions`, zones → `serving.*` (copies) ; `gold.predictions` → `serving.predictions_minute` et `serving.scoring_activity` (agrégats par minute, aucune ligne par trajet publiée) ; TRUNCATE + INSERT (idempotent, vues conservées) ; horodatages en TIMESTAMP_NTZ (heure locale NY) ; source `auto` = gold → dev → sample → mock ; 7 vues `v_*` (cellules < 10 trajets retirées, seuil MAE test × 1,3). Vues, masquage et droits testés sur PostgreSQL 16 ; lecture Delta + écriture JDBC pas encore lancées dans le conteneur Spark.

#### T1.11 — Catalogue v1 — S — ✅
- **Quoi :** décider du format (D-04). Remplir le catalogue à partir du contrat : pour chaque table, couche, propriétaire, source, colonnes, données personnelles oui/non, règles qualité, rétention.
- **Fini quand :** toutes les tables du §2 sont décrites.
- **Trace :** 2026-12-13 · Salma · ✅ · commit 559182a · D-04 tranché : `governance/build_catalog.py` génère `catalog.yml` + `catalog.html` (lignage Mermaid) à partir de `contracts.py` (+ `bronze.py`, `quarantine.py`) et de `governance/catalog_meta.yml` (propriétaire, source, qualité, rétention, données personnelles, accès, amont) ; 20 objets dont les 6 tables du contrat ; refuse une table du contrat sans fiche ; `--check`.

### Phase 2 — Branchement sur le réel et compléments

#### T2.1 — Réconciliation Gold — M — ✅
- **Quoi :** `spark/gold/reconcile.py` : `MERGE` Delta sur `trip_id` de `silver.trips` vers `gold.trips`, frontière au 01/01/2025.
- **Fini quand :** test d'idempotence passé (on rejoue un lot, les comptages ne bougent pas), résultat noté dans la Trace pour le rapport.
- **Trace :** branche `manal/T2.1-reconcile`. Commande : `spark-submit spark/gold/reconcile.py`. Gold = lignes `batch` avant le 01/01/2025 + lignes `stream` à partir du 01/01/2025 ; `MERGE` sur (`pickup_date`, `trip_id`), seules les lignes nouvelles ou modifiées entrent dans le `MERGE` ; suppressions dans une étape séparée. Construit aussi `dim.zones` (265 zones, depuis le CSV TLC). 1er passage : 10 930 287 lignes insérées (batch 10 822 569 + stream 107 718), 0 hors frontière. **Idempotence :** (1) relance sans changement → insérées 0 · mises à jour 0 · supprimées 0 · fichiers +0 −0 · version Delta 3 → 3 ; (2) rejeu complet du flux Silver (checkpoint supprimé, 111 981 événements relus en 3 micro-lots) → `silver.trips` stream reste 107 718, quarantaine stream 4 263, puis réconciliation → 0 · 0 · 0, version 3 → 3, 10 930 287 `trip_id` distincts. Correctif T1.6 : la quarantaine streaming passe par un `MERGE` sur son contenu (avant : `txnVersion`, qui laissait passer des doublons avec un nouveau checkpoint).

#### T2.2 — Robustesse streaming — M — ✅
- **Quoi :** tester arrêt et redémarrage des jobs continus, vérifier les checkpoints, mesurer le taux de rejet GE sur 2025 (il devrait refléter les changements de 2025).
- **Fini quand :** aucun doublon ni perte après un redémarrage, chiffres notés dans la Trace.
- **Trace :** branche `manal/T2.2-robustesse`. Rejeu complet janvier–février 2025 (15 %, ×600) avec deux incidents : (1) `docker kill` (SIGKILL) de `bronze-stream` et `silver-stream` en plein micro-lot, relance 3 min plus tard → reprise au lot interrompu (Bronze lot 87, offsets Kafka 212 568 → 212 729 ; Silver lot 10, versions Bronze 84 → 89) ; (2) mise en veille du PC pendant 7 h 30 (toute la chaîne gelée) → reprise seule au réveil. **Bilan :** Postgres 1 057 916 trajets distincts ; topic 1 058 768 événements, dont 852 renvoyés en double par Debezium au réveil (livraison « au moins une fois ») ; Bronze stream 1 058 768 lignes = chaque offset exactement une fois ; Silver stream 1 029 464 lignes, `trip_id` uniques ; quarantaine stream 28 451 ; Silver + quarantaine = 1 057 915 (1 collision de `trip_id` entre deux trajets différents, dédoublonnée comme en batch). **Taux de rejet 2025 : 2,69 %** (2024 : 2,86 %) — `montant_negatif` 1,66 %, `duree_hors_1_180` 0,90 %, `depart_apres_arrivee` 0,10 %, `trajet_immobile` 0,02 %, `vitesse_aberrante` 0,01 %, `date_hors_periode` 4 lignes. Correctif : la quarantaine streaming ne compare plus `_ingestion_ts` (un événement renvoyé dans un autre micro-lot aurait créé un doublon), test ajouté. Gold réconciliée : 11 852 033 lignes (921 746 insérées, version 3 → 4). **Compactage** (`spark/silver/compact.py`, `OPTIMIZE` sur la partie streaming) : Bronze 275 → 1 fichier, Silver 2025 115 → 59 (un par jour), quarantaine 57 → 1, lignes inchangées ; relancé : +0 −0 ; services streaming sans erreur pendant le compactage.

#### T2.3 — Modèle 1 sur données réelles — H — ✅
- **Quoi :** réentraîner sur `silver.trips` réel (si R2 est en retard, rester sur l'échantillon), enregistrer dans le registre MLflow, écrire `gold.model_versions`.
- **Fini quand :** version `duration_gbt-v1` en `production` dans le registre et dans `gold.model_versions`.
- **Trace :** 2026-12-09 · Hajar · 🔄 · branche `hajar/T2.3-model-versions`, commit `T2.3: gold.model_versions depuis le registre` · `ml/model_versions.py` : `gold.model_versions` réécrite depuis le registre MLflow (MERGE sur `model_version`, relue avec `check_schema(..., check_nulls=True)`) ; statut = alias `production` du registre (plus ancienne → `retired`, plus récente → `candidate`) ; promotion : `spark-submit ml/model_versions.py --promote <version>`. Mise à jour automatique à la fin de `train_regression.py`, `train_classifier.py` et `compute_monitoring.py`. **`duration_gbt-v1` et `degradation_lr-v1` en `production`** dans le registre et dans `gold.model_versions` (échantillon et historique de développement ; 2 lignes, relance idempotente). **Reste** : réentraîner sur `silver.trips` réelle dès R2.
  2026-12-20 · Hajar · 🔄 · branche `hajar/T2.4-skip-change-commits`, commit `T2.3: registre MLflow copié sur le serveur de S` · **registre passé du dossier local `mlruns/` au serveur MLflow de S** (§2.1), que lisent `score-stream` et le DAG : `ml/migrate_registry.py` recopie runs (paramètres, métriques, dates), artefacts (modèle, `feature_stats/`, `psi_reference/`) et versions **avec les mêmes numéros** (`duration_gbt-v1`/`v2`, `degradation_lr-v1`/`v2`) et les alias (`duration_gbt-v1` et `degradation_lr-v2` en `production`) ; idempotent (relance : rien de copié). Vérifié avec le serveur : scoring de l'échantillon MAE 4,119 et monitoring (574 cases en alerte) identiques au registre local. **Attention** : le DAG lance les jobs dans `spark-master`, qui lit `.env` : il faut `MLFLOW_TRACKING_URI=http://mlflow:5000` dans `.env` (sinon les jobs retombent sur `mlruns/` local) et `docker compose -f docker/compose.ops.yml up -d mlflow` démarré. **Reste** : vérifier v1 sur la vraie Silver (copie du lakehouse de M).
  2026-12-20 · Hajar · ✅ · branche `hajar/T2.5-monitoring-reel` · **v1 validé sur la vraie `silver.trips`** (tables de M), sans réentraînement : v1 a été appris sur les Parquet 2024 passés par le même `to_silver` de `spark/common` (seules différences : les 2 règles de D-05 ajoutées ensuite, 0,04 % des lignes, et le sel du `trip_id`, qui n'entre pas dans les features). Sur sa période de test (18–31/12/2024, 1 338 259 trajets de Silver) : **MAE 4,62 · RMSE 7,28** contre 4,60 / 7,26 à l'entraînement. `duration_gbt-v1` en `production` dans le registre (serveur MLflow de S) et dans `lakehouse/gold/model_versions` (`check_schema` OK) : critère « Fini quand » rempli.


#### T2.4 — Scoring streaming — H — ✅
- **Quoi :** `ml/scoring/score_stream.py` charge le modèle depuis MLflow et score les trajets 2025 qui arrivent dans Silver → `gold.predictions`.
- **Fini quand :** les prédictions arrivent en continu pendant le rejeu.
- **Trace :** 2026-12-10 · Hajar · 🔄 · branche `hajar/T2.4-score-stream` · commencé sans attendre R2 : script testé sur l'échantillon Silver lu comme un flux Delta.
  2026-12-10 · Hajar · 🔄 · branche `hajar/T2.4-score-stream`, commit `T2.4: scoring streaming` · **`ml/scoring/score_stream.py`** : flux Delta sur `silver.trips`, trajets `_source = 'stream'` seulement, `foreachBatch` → features + modèle (même code que le batch, nouveau `ml/scoring/predict.py`) → `check_schema(..., check_nulls=True)` → `MERGE` sur (`trip_id`, `model_version`) ; checkpoint `lakehouse/_checkpoints/score_stream_<source>` ; micro-lot toutes les 30 s (`--trigger-seconds`), `--available-now` pour un rattrapage. **Version notée = alias `production`, relu à chaque micro-lot** : une promotion (`ml/model_versions.py --promote`) bascule le scoring sans redémarrage ; `--extra-version` note en plus une candidate. **Tests** : échantillon (`--include-batch`) → 5 micro-lots, 842 674 trajets, MAE 4,119 = batch, aucun doublon, relance avec le même checkpoint = rien refait ; **flux réel simulé** (lakehouse temporaire, trajets du 05/01/2025 écrits par tranches pendant que le job tourne) : chaque tranche notée en 15–35 s, 50 trajets `batch` glissés dans le flux ignorés, biais de v1 déjà +1,8 à +3,6 min ce jour-là ; **promotion de v2 pendant que le job tourne** → lot suivant noté par v2 (biais −0,04 min contre +2,27 pour v1 sur la même tranche), reprise au bon lot après redémarrage ; v1 remis en production après le test. Aussi : sans `--model-version`, les scripts prennent maintenant la version **en production** (avant : la dernière enregistrée, qui serait `duration_gbt-v2` candidate) ; `score_batch.py`, `train_classifier.py` et `compute_monitoring.py` en profitent. **Reste** : (1) **M** : service Docker du job continu (D-07, `docker/` est ton dossier) : commande `spark-submit ml/scoring/score_stream.py`, même image et même `.env` que Spark, `restart: unless-stopped` ; (2) lancer sur la vraie Silver streaming (R2) et vérifier pendant le rejeu (« Fini quand »).
  2026-12-20 · Hajar · 🔄 · branche `hajar/T2.4-skip-change-commits` · demande de M (13/12) : lecture en flux avec `skipChangeCommits` (les MERGE et le compactage de Silver ne coupent plus le flux) ; service `score-stream` de M (profil `scoring`) relu : il lit le registre sur le serveur MLflow de S (`http://mlflow:5000`), d'où la copie du registre local vers ce serveur (T2.3).
  2026-12-21 · Hajar · 🔄 · branche `hajar/T2.4-chargement-cluster`, commit `T2.4: modèle chargé dans un dossier partagé (cluster)` · bug trouvé par M (T3.1) : avec le serveur MLflow et le vrai cluster (`spark://spark-master:7077` + `spark-worker`), `load_spark_model` téléchargeait le modèle dans le `/tmp` du driver, invisible des exécuteurs → `FileNotFoundException …/sparkml/metadata/part-00000` (reproduit). Correctif de M repris dans `ml/registry.py` : téléchargement dans `dfs_tmpdir()` (`lakehouse/_tmp/mlflow`, monté sur les deux conteneurs), effacé après chargement. Sert `score_batch.py`, `score_stream.py` (via `ml/scoring/predict.py`) et `compute_monitoring.py`. Vérifié en mode cluster sur l'échantillon : MAE 4,111, monitoring 570 cases en alerte et `risk_score` rempli, comme avant ; dossier temporaire vide après. Le message `ERROR … No FileSystem for scheme "mlflow-artifacts"` à l'enregistrement est sans effet : `mlflow.spark.log_model` essaie d'abord d'écrire directement vers le serveur, échoue, puis passe par `dfs_tmpdir()` (déjà en place) ; le modèle est bien enregistré.
  2026-12-20 · Hajar · 🔄 · branche `hajar/T2.5-monitoring-reel` · **sur la vraie `silver.trips`** : `score_stream.py --source silver --available-now` a noté **les 1 029 464 trajets du flux 2025** en 16 micro-lots (~30 s chacun), `trajets _source = batch` ignorés, `check_schema` OK, MERGE sans doublon ; biais de v1 de +1,3 à +2,9 min selon les lots. Checkpoint `lakehouse/_checkpoints/score_stream_silver` : le service `score-stream` reprendra après ces trajets. **Reste** (« Fini quand ») : le voir noter en direct pendant un rejeu.
  2026-12-21 · Hajar · ✅ · branche `hajar/T3.3-rejeu-direct` · **prédictions en continu pendant un vrai rejeu** : chaîne complète lancée sur mon poste (rejeu → PostgreSQL → Debezium → Kafka → Bronze → Silver → `score_stream.py`, mêmes commandes que les services de M) dans un lakehouse séparé (`LAKEHOUSE_ROOT=lakehouse/_live`, pour ne pas mélanger avec la Silver de M : mon sel peut différer). Rejeu à ×600 du 03/01/2025 0 h au 07/01 soir (15 %) : 67 385 trajets insérés = 67 385 en Bronze → 65 129 en Silver + 2 256 en quarantaine → **65 129 prédictions, 0 doublon, 0 trajet Silver sans prédiction**. Micro-lots notés au fil du rejeu (6 lots, 5 000 à 15 000 trajets, 48–115 s) : v1 MAE 4,3–4,6, biais +2,4 à +2,8 min. **Promotion de v2 pendant que le job tourne** → lot suivant noté par v2 sans redémarrage (biais +0,15 à +0,39). Job tué par manque de mémoire (code 137, 4 jobs Spark dans les 8 Go de Docker) puis relancé : reprise au checkpoint, rien refait. Après : alias remis sur v1 (v2 candidate), connecteur, slot, table `trips_2025` et topic supprimés (sinon un vrai rejeu sur ce poste repartirait du 07/01).

#### T2.5 — Monitoring réel — H — ✅
- **Quoi :** `ml/monitoring/compute_monitoring.py` calcule `gold.monitoring_hourly` sur les vraies prédictions (référence de PSI = 2024). Annoncer R3 dans le Journal.
- **Fini quand :** la dérive est visible après le 05/01/2025.
- **Trace :** 2026-12-20 · Hajar · 🔄 · branche `hajar/T2.5-monitoring-reel` · tables réelles de M reçues (zip du 20/12 : `silver.trips` 11 852 033 trajets dont 1 029 464 en flux, `dim.zones` 265) ; vérifiées : `check_schema(..., check_nulls=True)` OK, `trip_id` unique, comptes identiques à ceux de M. Chaîne réelle lancée en `--source silver`.
  2026-12-20 · Hajar · ✅ · branche `hajar/T2.5-monitoring-reel`, commit `T2.5: monitoring réel et cube sur Silver réelle` · chaîne réelle en `--source silver` → `lakehouse/gold/` : **`gold.predictions`** 4 611 279 lignes (v1 sur 04–31/12/2024 en batch : 3 227 368, MAE 4,755 ; v1 sur le flux 2025 : 1 029 464 ; v2 candidate sur 10–28/02 : 354 447), **`gold.monitoring_hourly`** 230 276 lignes, **`gold.model_versions`** 4 versions ; toutes passent `check_schema(..., check_nulls=True)` sans doublon. **Dérive visible après le 05/01/2025** (critère rempli), zone 0 de v1 : heures en alerte 27,5 % avant les fêtes → 31,7 % fêtes → **96,4 % du 05 au 19/01** → 70,9 % ensuite ; biais hebdomadaire −2,07 min (sem. du 09/12) → **+2,71** (sem. du 06/01) ; durée médiane réelle 14,6 → 11,5 min ; PSI médian 0,035 → 0,109. Mêmes chiffres que l'historique de développement. **v1 contre v2, mêmes 354 447 trajets du 10 au 28/02** : MAE 4,23 → 3,42, biais +2,17 → −0,30 min, heures en alerte 79,6 % → 3,0 %. À savoir : le flux 2025 = 15 % des trajets (D-02), donc ~680 trajets par heure contre ~5 600 en décembre ; la nuit, certaines heures de 2025 n'ont que 30–50 trajets et leur PSI s'envole (max 2,46) par simple effet d'échantillon : c'est pourquoi le PSI n'entre pas dans l'alerte (D-06). **R3 atteinte.**


#### T2.6 — Modèle 2 — H — ✅
- **Quoi :** classification « MAE > seuil l'heure suivante » sur les fenêtres heure × zone. Traiter le manque de positifs avant 2025 (D-03). Comparer à la règle de seuil. Remplir `risk_score`.
- **Fini quand :** rappel, précision, F1, PR-AUC comparés à la règle de seuil, et run visible dans MLflow.
- **Trace :** 2026-12-06 · Hajar · 🔄 · branche `hajar/T2.6-modele2` · commencé en avance (en attendant R2) : historique de monitoring de développement construit depuis les Parquet déc. 2024 – fév. 2025 (`--source raw_all` → `lakehouse/dev/`), `ml/monitoring/risk_features.py`, `ml/training/train_classifier.py`, `risk_score` rempli par `compute_monitoring.py`.
  2026-12-07 · Hajar · ✅ · branche `hajar/T2.6-modele2`, commit `T2.6: modèle 2 et risk_score` · **Historique** : `duration_gbt-v1` appliqué aux Parquet 04/12/2024–28/02/2025 (10 093 190 trajets → `lakehouse/dev/gold_predictions`, MAE 4,77 déc. / 4,40 janv. / 4,20 fév.) puis `compute_monitoring --source raw_all` (280 736 lignes, `check_schema` OK). **Modèle 2** (`train_classifier.py`) : régression logistique MLlib, 18 features (`ml/monitoring/risk_features.py` : MAE/RMSE/PSI/volume/couverture/valeurs manquantes de l'heure, MAE 1 h et 2 h avant, moyennes 3 h et 24 h, heure suivante), pondération équilibrée, régularisation et seuil de décision choisis sur la validation. **Test (16–28/02/2025, 16 146 fenêtres, 12 % positives)** : règle « alerte maintenant ⇒ alerte ensuite » rappel 0,633 · précision 0,615 · F1 0,624 · PR-AUC 0,640 ; **modèle 2 rappel 0,722 · précision 0,625 · F1 0,670 · PR-AUC 0,726** → **`degradation_lr-v1`** (run `95eadcc885a74eec9d34faaaadbca552`, seuil de décision 0,7). `compute_monitoring.py` remplit `risk_score` dès qu'un `degradation_lr` est enregistré (vérifié : 100 % des lignes, historique et échantillon). À savoir : `risk_score` est un score (pondération des classes, moyenne ≈ 0,6), à comparer au seuil 0,7, pas une probabilité calibrée. **Constat important (§10)** : après le 05/01/2025 la MAE de v1 **baisse** (trajets plus courts, durée médiane 14,6 → 11,5 min) ; la dérive se voit dans le **biais** (−2,1 min en déc. → +2,7 min la semaine du 06/01) et le **PSI** (zone 0 : 0,05 → 0,105), pas dans la MAE.

#### T2.7 — Cube Spark SQL — H — ✅
- **Quoi :** vues du cube (dimensions modèle, version, zone, période ; mesures MAE, RMSE, volume, dérive) + 3–4 requêtes d'exemple dont les résultats vont dans `docs/`.
- **Fini quand :** les requêtes tournent sur les données réelles.
- **Trace :** 2026-12-09 · Hajar · 🔄 · branche `hajar/T2.7-cube`, commit `T2.7: cube Spark SQL et requêtes d'exemple` · `spark/gold/build_cube.py` : fait heure × zone × version (sommes additives de `gold.predictions` + PSI, alerte, risque de `gold.monitoring_hourly` + `dim.zones`, repli sur `taxi_zone_lookup.csv` tant que `dim.zones` n'existe pas) ; cube par `GROUPING SETS` Spark SQL, 10 niveaux (version, mois, semaine, jour, heure, type de jour × heure, arrondissement, arrondissement × semaine, zone, zone × semaine) ; mesures n_trips, MAE, RMSE, **biais**, durées moyennes, PSI pondéré, heures en alerte, risque moyen ; table Delta hors contrat `cube_quality` (réécrite à chaque lancement : idempotent ; `lakehouse/gold/`, `sample/` ou `dev/` selon la source) + vue `cube_quality`. 4 requêtes d'exemple (filtre ≥ 10 trajets, RGPD) : résultats sur l'historique déc. 2024 – fév. 2025 dans **`ml/cube_examples.md`** (dans `ml/` plutôt que `docs/`, hors de mon bloc). Constats : biais −2,1 → +2,7 min la semaine du 06/01/2025 ; Queens −1,65 → +4,64 min ; MAE la plus forte 14 h–17 h en semaine ; aéroports JFK (MAE 8,6) et LaGuardia (7,6) parmi les zones à fort volume les moins fiables. Échantillon : 610 lignes OK. **Reste** : relancer sur les tables Gold réelles (R3).
  2026-12-10 · Hajar · 🔄 · branche `hajar/T2.7-cube-d06`, commit `T2.7: cube relancé avec la règle d'alerte D-06` · cube reconstruit sur l'historique et l'échantillon après D-06 et `degradation_lr-v2` ; `ml/cube_examples.md` régénéré : seules les heures en alerte et le risque moyen changent (MAE, biais, PSI identiques) ; ex. heures en alerte, semaine du 09/12 : 8 842 → 3 688, semaine du 06/01 : 7 948 → 6 119 (les cases à 1–2 trajets ne comptent plus). **Reste** : relancer sur les tables Gold réelles (R3).
  2026-12-20 · Hajar · ✅ · branche `hajar/T2.5-monitoring-reel` · cube relancé sur les tables réelles (`--source silver`) avec la vraie `dim.zones` de M : 4 762 lignes, 10 niveaux ; `ml/cube_examples.md` régénéré depuis le réel (en-tête : trajets 2025 = 15 %, comparer biais et MAE, pas les volumes). Q2 réel : Manhattan −0,89 → +2,06, **Queens −2,66 → +4,64** (« avant » un peu différent de l'historique de développement, car les 1er–5/01 n'y pèsent que 15 %) ; v2 après : Manhattan −0,30, Queens −0,62. Critère « les requêtes tournent sur les données réelles » rempli.


#### T2.8 — Superset — S — ✅
- **Quoi :** dashboard métier sur `serving` : les 4 KPI → décisions (§0), filtres zone/période/version. Construit sur les tables de test, puis rebranché au réel après R3 (aucun changement nécessaire si le contrat est respecté). Export JSON dans `dashboards/superset/`.
- **Fini quand :** le dashboard s'importe sur une installation propre.
- **Trace :** 2026-12-13 · Salma · 🔄 · procédure dans `dashboards/superset/README.md`. Puis dashboard « ModelWatch — décisions » créé par l'API REST (`dashboards/superset/superset_setup.py`, idempotent) sur le Mac de Salma : base `ModelWatch serving` en `mw_lecture`, 4 datasets, 8 graphiques (MAE par version, MAE v1 vs seuil, PSI, risque modèle 2, heures en alerte, MAE par zone, zones à examiner, versions), 4 filtres natifs (période, version, zone, arrondissement) ; export `dashboards/superset/modelwatch_dashboard.zip`. Données : tables de test chargées directement dans `serving` par `scripts/seed_serving_mock.sql` (même logique que T0.8, sans Spark). Vérifié : `mw_lecture` lit les vues (62 809 lignes) et est refusé sur `serving.monitoring_hourly`. À savoir : `compose.ops.yml` force `platform: linux/amd64` pour Superset (l'image arm64 d'apache/superset:4.1.4 plante sur Mac Apple Silicon : « exec format error »). Reste : contrôle visuel du rendu et import sur une installation propre.

#### T2.9 — Grafana — S — ✅
- **Quoi :** monitoring temps réel : lag et débit Kafka (via le compose socle), trajets scorés par minute, MAE glissante, PSI, alerte au-dessus du seuil. Provisioning dans `dashboards/grafana/`.
- **Fini quand :** les panneaux bougent pendant le rejeu et l'alerte se déclenche sur la semaine du 05/01/2025.
- **Trace :** 2026-12-13 · Salma · 🔄 · commit 559182a · `dashboards/grafana/` : source PostgreSQL en `mw_lecture` (mot de passe depuis `.env`), dashboard « ModelWatch — monitoring temps réel » provisionné (11 panneaux : état d'alerte, heures en alerte, MAE horaire vs seuil, PSI, MAE glissante 60 min + biais glissant 24 h, débit, activité du scoring, risque modèle 2, chronologie des alertes, zones en alerte), rafraîchi toutes les 10 s ; volumes ajoutés dans `compose.ops.yml`. Requêtes testées sur PostgreSQL 16. Limite : lag Kafka non affiché (pas d'exporteur Prometheus). Reste : vérifier pendant le rejeu. 2026-12-23 · Salma · ✅ (avec limite) · validée sur les tables Gold réelles : alerte déclenchée sur la semaine du 05/01/2025, captures dans les sections 6–7. **Non testé : panneaux pendant un rejeu en direct** (rejeu + scoring + monitoring + publication trop lourds pour le poste de S) ; lag Kafka non affiché. M et H informées.

#### T2.10 — Sécurité — S — ✅
- **Quoi :** rôles PostgreSQL `ingestion` / `analyste` / `lecture`, rôles équivalents dans Superset et Grafana, `.env.example` à jour.
- **Fini quand :** le rôle `lecture` ne voit que les vues masquées de `serving` (vérifié et noté).
- **Trace :** 2026-12-13 · Salma · 🔄 · commit 559182a · rôles `mw_ingestion` / `mw_analyste` / `mw_lecture` créés par `publish_serving.py` (mots de passe `.env`) ; PUBLIC sans droits sur `modelwatch`, `public`, ni connexion à airflow/mlflow/superset ; vérification à chaque publication : `mw_lecture` lit les vues, aucune cellule < 10, refus sur `serving.monitoring_hourly` (testé sur PostgreSQL 16). Superset Gamma / Grafana Viewer documentés. Reste : vérification sur ops-postgres.

#### T2.11 — DAG complet — S — ✅
- **Quoi :** remplacer les `echo` par les vrais scripts au fur et à mesure qu'ils arrivent dans `main`. Checkpoint GE bloquant.
- **Fini quand :** un run complet est vert, avec capture d'écran dans `docs/`.
- **Trace :** 2026-12-13 · Salma · 🔄 · commit 559182a · même DAG que T1.9 : les vrais scripts de main sont appelés automatiquement, contrôle GE bloquant. Reste : run vert + capture dans `docs/`. 2026-12-23 · Salma · ✅ · run complet de `modelwatch_batch` vert dans l'UI sur le poste de S le 21/12 (13 min 07 ; `run_training`, grille `smoke`, `source=sample`, `publish_source=gold` ; téléchargement sauté, données déjà présentes). Capture : `docs/rapport/figures/airflow_run_vert.jpg`. Run sur les données complètes : test de M du 22/12 (T3.1).

### Phase 3 — Intégration

#### T3.1 — Test bout en bout — M — ✅
- **Quoi :** clone propre → `.env` → les deux compose → téléchargement → DAG → rejeu → dashboards. Chaque bug est noté au §10 avec la responsable du bloc concerné, qui le corrige.
- **Fini quand :** la procédure du README marche sans étape manuelle non documentée.
- **Trace :** 21/12 · Manal · `manal/T3.1-bout-en-bout` · procédure écrite dans le README (« Lancement », étapes 1–5) puis suivie dans un clone propre de la branche (`C:\Projects\ModelWatch_T31`, projets Docker `modelwatch-t31` / `modelwatch-ops-t31`, volumes neufs ; version « légère » : rejeu arrêté après ~15 min). **Étapes 1–4 (bloc M) ✅**, mêmes chiffres que l'environnement de M : téléchargement 6 fichiers (292 Mo, 3 min) ; Bronze 11 148 511 ; Silver 10 822 569 (2,86 % en quarantaine, 7 021 doublons) ; `run_checks` OK ; Gold 10 822 569 + 265 zones ; rejeu 153 110 trajets = topic = Bronze stream = Silver 147 819 + quarantaine 5 291 (reprise par checkpoint après arrêt) ; Gold 10 970 388. **Étape 5 (bloc H)** : modèle 1 en `--grid smoke` (la grille `quick` prend plusieurs heures sur le worker 2 cœurs/2 Go ; MAE test 4,77 vs baseline 4,89) ; deux bugs trouvés (§10) : ordre des étapes (modèle 2 avant le monitoring dont il dépend) et chargement du modèle par `score_batch.py` avec le serveur MLflow ; avec la correction testée dans le clone et l'ordre corrigé, scoring (10 970 388 trajets, MAE 4,55), monitoring (293 981 lignes), modèle 2 (rappel 0,73 vs 0,59 pour la règle de seuil), monitoring avec `risk_score` et cube (4 322 lignes) ✅. Corrigé dans le README : prérequis mémoire (autres conteneurs à arrêter : un job Spark s'est bloqué, VM Docker en swap), arrêt du seul temps réel (`--profile streaming stop` arrêtait tout le socle), attente avant la réconciliation, ordre de l'étape 5, durée de l'entraînement, rubrique « En cas de problème » (mémoire, antivirus qui inspecte le HTTPS et bloque `pip` au build de l'image MLflow, ports). **Reste** : correction de `ml/registry.py` (H), ordre du DAG (S), puis partie S (DAG, publication `serving`, Superset, Grafana) à tester quand elle sera prête.
22/12 · Manal · `manal/T3.1-partie-S` · partie S testée dans un clone propre de `main` (9919bee), volumes ops neufs, lakehouse vidé : README étape 6 ajoutée (secrets à remplir, `compose.ops.yml`, activer le DAG avant de le lancer, paramètres, dashboards, mémoire). **`modelwatch_batch` vert de bout en bout** (`run_training`, grille `smoke`) : Bronze → Silver + GE → contrôle GE → réconciliation → modèle 1 (MAE test 4,77 vs baseline 5,37, 70 min) → scoring → monitoring → modèle 2 → monitoring `risk_score` → cube → publication ; `serving` : 265 zones, 2 versions, 277 703 lignes de monitoring, 132 371 lignes de prédictions par minute. `superset_setup.py` : dashboard créé (8 graphiques) ; Grafana répond (`/api/health` OK, dashboards provisionnés sans erreur). Points notés : un DAG lancé en pause reste en attente ; 1er essai de `silver_batch_ge` perdu (exécuteur sans signe de vie) car Windows manquait de mémoire avec 12 Go donnés à Docker sur 16 Go : relancé avec `airflow tasks clear` après arrêt de Kafka, Connect et Postgres du socle (conseil ajouté au README) ; seule adaptation au clone : `SPARK_MASTER_CONTAINER` (nom de projet Docker différent, non versionné).

#### T3.2 — Catalogue + RGPD — S — ✅
- **Quoi :** catalogue complet + lignage Bronze → Silver → Gold → serving ; `governance/rgpd.md` : finalité, minimisation, pseudonymisation, rétention Bronze 90 jours, droits, risque de ré-identification (cas NYC 2014).
- **Fini quand :** chaque table a sa fiche dans le catalogue.
- **Trace :** 2026-12-13 · Salma · ✅ · commit 559182a · catalogue complet avec lignage sources → Bronze → Silver → Gold → serving → dashboards (`governance/catalog.html`) ; `governance/rgpd.md` : finalité, minimisation, pseudonymisation, cas NYC 2014, k = 10, rôles, conservation (Bronze 90 jours), droits.

#### T3.3 — Seuil + scénario de démo — H — ✅
- **Quoi :** fixer le seuil (D-06) ; écrire `docs/soutenance/demo.md` (5–7 min) : état normal → rejeu du 05/01/2025 → hausse du PSI et de la MAE → alerte Grafana → décision lue dans Superset → réentraînement.
- **Fini quand :** scénario joué une fois sur la chaîne réelle.
- **Trace :** 2026-12-10 · Hajar · 🔄 · branche `hajar/T3.3-seuil` (locale) · règle d'alerte D-06 mesurée sur l'historique réel et implémentée (biais glissant 24 h + volume minimal) ; vérifiée : `check_schema` OK, recalcul `--since` identique au calcul complet ; sur l'échantillon, les cases en alerte passent de 7 370 à 574. **En attente** : validation de D-06 par M et S (définition de `alert`, §2.3), puis fusion, réentraînement du modèle 2 et scénario de démo.
  2026-12-10 · Hajar · 🔄 · branche `hajar/T3.3-seuil`, commit `T3.3: pas d'alerte sans durée connue (contrat §2.3)` · **D-06 validé par M et S**, définition de `alert` reportée au §2.3. Ajout : `alert` reste `false` quand l'heure n'a aucune durée connue (décision T0.2), même si le biais 24 h dérive ; aucun effet sur l'historique (54 603 cases en alerte avant comme après). `gold.monitoring_hourly` recalculée : historique de développement (280 736 lignes, zone 0 : 1 267 heures en alerte sur 2 088) et échantillon (574 cases en alerte au lieu de 7 370), `check_schema` OK. **Modèle 2 réentraîné** (même découpage que v1) : la règle de comparaison reste « MAE > seuil maintenant ⇒ MAE > seuil ensuite » (`alert` n'est plus cette règle depuis D-06), donc chiffres de la règle inchangés (F1 0,624, PR-AUC 0,640) ; **`degradation_lr-v2`** (run `747b268141a64ca58d276cae1c91c53d`) rappel 0,718 · précision 0,628 · F1 0,670 · PR-AUC 0,723. Sur ces nouvelles features, v1 tombe à précision 0,592 · F1 0,664 (sa feature `alert_now` a changé de sens) → **v2 promue en production**, v1 retirée ; `risk_score` recalculé avec v2. **Reste** : scénario joué une fois sur la chaîne réelle (scénario de démo rédigé, hors Git).
  2026-12-10 · Hajar · 🔄 · branche `hajar/T3.3-gbt-v2`, commit `T3.3: duration_gbt-v2 pour la démo` · **`duration_gbt-v2` préparé pour l'étape « réentraînement » de la démo, enregistré `candidate`, non promu** (run `1de6d6bf9f5344568d7da62b32f82f53`) : `train_regression.py` accepte `--source raw_all` et `--start`/`--end` ; entraîné sur le nouveau régime seulement (train 06–31/01/2025, 50 % des trajets ; validation → 09/02 ; test 10–28/02), profondeur 8 retenue comme v1. Test : MAE 3,43 · RMSE 5,57 (baseline 4,25 / 7,54, −19,2 %). **Mêmes 2 363 225 trajets du 10 au 28/02, v1 → v2 : MAE 4,24 → 3,43, RMSE 6,32 → 5,57, biais +2,15 → −0,33 min** ; heures « toutes zones » en alerte du 11 au 28/02 : 78 % → 2,1 % (seuil MAE de v2 : 4,46 min). v2 notée sur 10–28/02 dans `lakehouse/dev/gold_predictions` et `gold_monitoring_hourly` (`check_schema` OK). À savoir : le Mac en veille coupe l'entraînement (deux essais perdus) : capot ouvert pendant les ~35 min.
  2026-12-21 · Hajar · ✅ · branche `hajar/T3.3-rejeu-direct` · **scénario joué une fois sur la chaîne réelle** (partie H, même séance que T2.4) : rejeu de la semaine du 05/01 → scoring en continu → monitoring (`gold.monitoring_hourly` du rejeu, contrat OK) → **alerte « toutes zones » allumée avec v1** : 17 h sur 24 le 03/01 (le biais 24 h doit d'abord se remplir), 24/24 le 04/01, 22/22 le 05/01 → **promotion de v2 en direct** → bascule du scoring → **alerte éteinte** : 1 h sur 24 les 06 et 07/01 (MAE 3,37 et 3,28). À dire en démo : v2 a été entraînée sur 06–31/01, donc ses chiffres des 06–07/01 sont optimistes ; les chiffres hors échantillon sont ceux de février (§6 T2.5 : MAE 3,42, biais −0,30, alertes 3,0 %). **Réglages pour la répétition** : (1) à ×600, Silver et le scoring (`local[1]`) prennent du retard (60–115 s par micro-lot) : rejeu à ×200–300 ou démarrer 10 min avant ; (2) ne pas lancer le monitoring pendant que les 3 jobs continus tournent avec 8 Go pour Docker (arrêt mémoire) ; (3) démarrer le rejeu au moins 1 jour simulé avant le 05/01 (fenêtre 24 h). **Reste S** : écrans Grafana et Superset sur ces tables (publication).

### Phase 4 — Livrables

#### T4.1 — Schéma d'architecture — M — ✅
- **Fini quand :** schéma dans `docs/architecture/` (source + PNG), utilisé dans le rapport et les slides.
- **Trace :** 13/12 · Manal · `manal/T4.1-architecture` · `docs/architecture/architecture.dot` (Graphviz) + `architecture.png` + `architecture.svg` + `README.md` (lecture du schéma, déploiement, régénération). 7 colonnes (sources → ingestion → Bronze → Silver + GE → Gold → modèles → restitution), chemin batch en bleu, temps réel en orange, pilotage (Airflow, MLflow) en pointillés ; fond des boîtes = compose core / compose ops / table Delta. Fait avant T2.1 pour le rendu demandé par la prof (compose + architecture). **Laissés vides pour S** (à compléter par elle sur le schéma) : base qui porte `serving` et outil de catalogue (D-04). 14/12 · `manal/T4.1-schema-final` · cases remplies avec les réponses de S (Journal du 13/12), vérifiées dans son code : `serving` = base `modelwatch` d'`ops-postgres` (`scripts/publish_serving.py`) ; catalogue = `governance/catalog.yml` + `catalog.html` générés depuis le contrat (`governance/build_catalog.py`) + `rgpd.md` ; README du schéma mis à jour ; PNG et SVG régénérés. Reste : intégration dans le rapport (T4.2) et les slides.
28/12 · Manal · `manal/T4.6-readme` · ✅ · schéma intégré au rapport (figure 2.1, redessinée en TikZ et décrite composant par composant) et aux slides de H (diapo 5) ; PNG repris en tête du README.

#### T4.2 — Rapport : sections 1–3, 8 + assemblage — M — ✅
- **Fini quand :** rapport complet de 15–20 pages, relu, exporté en PDF.
- **Trace :** 22/12 · Manal · `manal/T4.2-rapport` · **`docs/rapport/sections_1_3_8.md`** (brouillon, ~4 250 mots) : 1. problématique, utilisateur et KPI → décisions, données, organisation en blocs ; 2. architecture (schéma de T4.1, pourquoi Lambda plutôt que Kappa, limites de Lambda et nos réponses, contrat entre blocs, déploiement D-01/D-02/D-07) ; 3. ingestion batch et CDC, Silver (`to_silver`, 10 règles, quarantaine), GE bloquant, réconciliation Gold et idempotence, robustesse du flux, test depuis un clone propre ; 8. limites, perspectives, conclusion. Chiffres tirés des Traces T0.3–T3.1. Reste : relecture, assemblage avec les sections 4–5 et 6–7 (titres et numéros de figures à harmoniser), PDF.
23/12 · Manal · `manal/T4.2-rapport` · **rapport en LaTeX** (`docs/rapport/latex/`, `pdflatex main.tex` deux fois, MiKTeX) : page de garde EMSI, résumé FR + abstract EN, sommaire, introduction, chapitres 1–8 (sections de H et S converties et resserrées, fond inchangé), conclusion, bibliographie (13 références) ; Times 12, titres bleu marine, figures et tableaux numérotés avec renvois ; **24 pages** au total (limite 25). Schéma d'architecture inclus en PDF vectoriel (`docs/architecture/architecture.pdf`, page à l'italienne). Écarts à faire valider : chap. 6, run vert du DAG (T3.1) à la place de « pas encore tourné d'un seul tenant » (S) ; capture `airflow_publication` retirée (place) ; phrase « célébrités » du cas NYC 2014 retirée (autre source que celle citée). Reste : relecture par H et S, PDF final.
27/12 · Manal · `manal/T4.2-rapport` · **révision selon les consignes de l'encadrante** : nouveau chapitre « Configuration et déploiement » (versions, services et ports, variables d'environnement sans valeurs, procédure de lancement, paramètres du DAG, durées) ; architecture redessinée en TikZ (figure verticale par couches) avec une description composant par composant et un tableau comparatif Lambda/Kappa ; chapitre ML restructuré (protocole d'évaluation, comparaison baseline/GBT sur 4 configurations, règles d'alerte comparées, modèle 2 comparé à une règle de persistance, interprétation après chaque résultat) ; figures DAG, lignage et dérive hebdomadaire redessinées (TikZ/pgfplots) ; captures recadrées et regroupées ; résumé et abstract sur deux pages ; page de garde ajustée ; mise à jour de la §6.2 de S (run du 21/12 et du 22/12) intégrée ; **25 pages**, compilation sans erreur. Le PDF n'utilise plus `docs/architecture/architecture.pdf`. Reste : relecture par H et S, PDF final. Puis mise en page : flèches des figures détournées des blocs, paragraphes sans retrait, bibliographie sur sa page, pages remplies jusqu'en bas, espace réduit sous les titres ; **26 pages** (dépassement léger accepté par Manal). Puis captures de H (`docs/screens/`, commit 1ae674e) intégrées à la place des anciennes : Superset (situation + recommandation, v1 contre v2) et Grafana (v1 en alerte, v2 stable), sections 7.3 et 7.4 réécrites pour les nouveaux tableaux de bord ; résumé et abstract enrichis ; **27 pages**. Dates d'exécution retirées du texte (seules restent les dates des données) ; captures présentées en fenêtres (coins arrondis, ombre) ; espaces des titres fixes. Rapport renommé : sources `docs/rapport/latex/Rapport_ModelWatch.tex` (`pdflatex Rapport_ModelWatch.tex` deux fois), PDF final **`docs/rapport/Rapport_ModelWatch.pdf`** ; **28 pages**.
28/12 · Manal · ✅ · fusionné dans `main` (2dd3629) ; dépôt nettoyé (brouillons et images non utilisées supprimés) ; chapitres relus par H et S.

#### T4.3 — Rapport : sections 4–5 — H — ✅
- **Fini quand :** sections remises à M avant R5.
- **Trace :** 2026-12-10 · Hajar · 🔄 · brouillon des sections 4 (cube Spark SQL) et 5 (exploration, features, modèles 1 et 2, monitoring, dérive du 05/01/2025, MLflow, limites) rédigé, avec une figure de la dérive hebdomadaire (MAE, biais, PSI) ; remis à M hors Git. **Reste** : chiffres sur les tables réelles (R2/R3), seuil D-06 et choix PSI / colonne `bias`.
  2026-12-20 · Hajar · ✅ · branche `hajar/T4.3-rapport`, commit `T4.3: sections 4–5 du rapport` · **`docs/rapport/sections_4_5.md`** + figure 1 (`docs/rapport/figures/derive_hebdo.png`, v1 seule, tirée du cube réel) dans Git pour l'assemblage (**M**). Tous les chiffres viennent de la chaîne réelle (`--source silver`) : v1 sur la vraie Silver (MAE 4,62), cube 4 762 lignes et Q2–Q4 réelles, alertes 27,5 % → 96,4 %, MAE mensuelle 4,75 / 4,40 / 4,20 ; ajouts : réentraînement v2 (février : MAE 4,23 → 3,42, biais +2,17 → −0,30, alertes 79,6 % → 3,0 %), registre sur le serveur MLflow, limites « flux à 15 % » (PSI gonflé, modèle 2 entraîné sur 100 %). Plus aucun `[À COMPLÉTER]`.

#### T4.4 — Rapport : sections 6–7 — S — ✅
- **Fini quand :** sections remises à M avant R5.
- **Trace :** 2026-12-13 · Salma · ✅ · commit 559182a · `docs/rapport/sections_6_7.md` (orchestration et restitution ; gouvernance, sécurité, RGPD), 3 captures à insérer (DAG, Superset, Grafana).

#### T4.5 — Slides — H — ✅
- **Quoi :** chacune prépare les diapos de son bloc avant R5 ; H assemble (10–15 diapos au total).
- **Trace :** 27/12 · Hajar · commit 30199e3 · **`docs/soutenance/ModelWatch_presentation.pdf`** (11 diapos : M 2–4, H 5–7, S 8–10, ouverture et conclusion communes) + **`docs/soutenance/ModelWatch_demo.mp4`** (enregistrement réel de la chaîne, 2 min 34 avec Airflow, de l'ingestion CDC aux tableaux de bord). Statut passé à ✅ le 28/12 par Manal à la demande de l'équipe.

#### T4.6 — README — M — ✅
- **Fini quand :** contient prérequis, lancement, données, démo, structure du repo.
- **Trace :** 28/12 · Manal · `manal/T4.6-readme` · README réorganisé pour un lecteur extérieur : présentation, module, encadrante et équipe ; tableau des livrables (rapport, présentation, vidéo, schéma, captures, fiche de contribution) ; architecture (schéma + versions D-01) ; structure du dépôt à jour ; prérequis à part ; lancement en 6 étapes conservé ; nouvelle section **Démo** (CDC et Kafka en direct, alerte Grafana sur le biais, recommandation Superset, promotion de la v2 par `ml/model_versions.py --promote`) ; nom du tableau de bord Grafana mis à jour ; numéros de tâche retirés des titres.

#### T4.7 — Fiche de contribution — M — ✅
- **Quoi :** tirée du Journal (§11) et de `git shortlog -sn`, validée par les trois membres.
- **Trace :** 28/12 · Manal · `manal/T4.6-readme` · **`docs/contributions.md`** : pour chaque membre, bloc, tableau des travaux par domaine avec les ID de tâche, chapitres du rapport et diapos ; travail commun ; commits (`git shortlog -sn --all` : H 44, M 42, S 15) ; tableau de validation. Reste : **validation par H et S** (date dans le tableau).
28/12 · Manal · `manal/T4.7-contribution` · ✅ · fiche validée par les trois membres (M, H et S, 27/12/2026), fusionnée dans `main` (e7b1bc2).

---

## 7. Couverture du cahier des charges

| Exigence CDC | Tâches | Couvert ? |
|---|---|---|
| Ingestion en flux (Kafka Connect / Debezium) | T1.3, T1.4 | ✅ |
| Lakehouse Delta Lake, médaillon Bronze/Silver/Gold | T1.4, T1.6, T2.1 | ✅ |
| Great Expectations à l'entrée de Silver | T1.5 | ✅ |
| Cube analytique Spark SQL | T2.7 | ✅ |
| ≥ 1 modèle Spark MLlib + feature engineering | T0.6, T1.7, T2.3, T2.6 | ✅ |
| DAG Airflow sur toute la chaîne + MLflow | T1.9, T2.11, T2.3 | ✅ |
| Dashboard métier Superset | T2.8 | ✅ |
| Monitoring temps réel Grafana | T2.9 | ✅ |
| Catalogue, sécurité, RGPD | T1.11, T2.10, T3.2 | ✅ |
| Lambda : deux chemins + réconciliation dans Gold | T1.4, T1.6, T2.1 | ✅ |
| Docker Compose local | T0.5, T0.7, T3.1 | ✅ |
| Repo Git : README, docker-compose, données ou script | T0.3, T4.6 | ✅ |
| Rapport 15–20 p. | T4.2, T4.3, T4.4 | ✅ |
| Soutenance 10–15 diapos + démo live | T4.5, T3.3 | ✅ |
| Fiche de contribution individuelle | T4.7 | ✅ |

---

## 8. Décisions

> Une décision prise = une ligne datée, avec qui a décidé et pourquoi.

| ID | Sujet | Décision | Qui / quand | Statut |
|---|---|---|---|---|
| D-00 | Répartition | Trois blocs indépendants reliés par un contrat de tables (§1–2), au lieu des rôles de la fiche de proposition | Manal, 06/12 | ✅ |
| D-01 | Versions de la stack | Branches éprouvées Spark 3.5 / Airflow 2 / MLflow 2 plutôt que Spark 4 / Airflow 3 / MLflow 3 (moins de risque d'API à 7 jours de la livraison) ; GX 1.x (0.18 n'est plus développé). Versions exactes : tableau « Versions figées » ci-dessous et `requirements.txt`. **Aucune image `latest`** | Manal, 06/12 | ✅ |
| D-02 | Charge en local | Rejeu de **15 %** des trajets 2025 (`REPLAY_SAMPLE_RATE=0.15`, sélection déterministe) à **×600** (`REPLAY_SPEEDUP=600` : 1 h de données en 6 s, janv.–fév. en ~2 h 20), date de départ réglable (`REPLAY_START`). Chaîne temps réel dans un profil Docker `streaming`, lancée seulement quand on en a besoin ; services ops idem | Manal, 13/12 | ✅ |
| D-03 | Modèle 2 : peu de positifs en 2024 | Fenêtre 1 h **par zone** (+ zone 0). **Tranché :** entraînement sur une partie de 2025 avec test postérieur (train 04/12/2024–02/02/2025, validation → 15/02, test → 28/02, sur un historique de monitoring de développement construit depuis les Parquet bruts) **et** pondération équilibrée des classes ; cible définie seulement si l'heure suivante a ≥ 10 durées connues (sinon bruit). Constat : avec le seuil provisoire (5,98 min), les positifs ne sont pas rares (12–14 % des fenêtres) | Hajar, 07/12 | ✅ |
| D-04 | Outil de catalogue | Catalogue YAML versionné généré à partir du contrat (`governance/build_catalog.py` → `governance/catalog.yml` + `catalog.html` avec lignage) ; OpenMetadata/DataHub trop lourds en local | Salma, 13/12 | ✅ |
| D-05 | Features et règles de nettoyage | **Features du modèle 1, toutes connues au départ** ; agrégats calculés sur la période d'entraînement seulement : `hour`, `dow`, `is_weekend`, `is_holiday`, `passenger_count_f` (1–6, sinon −1 = inconnu), `vendor_id`, médiane de durée par paire de zones, par paire × tranche de 3 h et par zone de départ/arrivée (repli zone puis global sous 30 trajets), distance médiane par paire, log du nombre de trajets de la paire. **Exclues** : `trip_distance` (connue à l'arrivée : fuite ; remplacée par la distance médiane de la paire), montants, `payment_type`, `dropoff_ts`. Filtre d'entraînement dans `ml/` : distance = 0 exclue (1,2 %) ; le scoring note tous les trajets de Silver. **Règles de nettoyage pour Silver/GE** : `montant_negatif` **confirmée** (86,5 % des montants négatifs ont un jumeau exact à +x $ ; les 12 % sans jumeau, 0,2 % des trajets, sont des remboursements isolés : perte acceptée) ; règles existantes confirmées ; **2 nouvelles proposées à M** : `vitesse_aberrante` (> 80 mph, 929 lignes, 0,01 %) et `trajet_immobile` (durée > 60 min et < 1 mph, 3 852 lignes, 0,04 %) ; pas de règle sur `passenger_count`, les zones 264/265 ou la distance nulle (traités côté modèle). Baseline paire de zones sur déc. 2024 : MAE 5,66 min. Détails et chiffres : `ml/training/exploration_2024.md` | Hajar, 06/12 · règles acceptées par Manal le 13/12 (ajoutées en T1.5) | ✅ |
| D-06 | Seuil métier de MAE | **Validé par M et S le 10/12** (définition de `alert` au §2.3, schéma inchangé) : `alert` = (≥ 30 durées connues dans l'heure **et** MAE > MAE de test × 1,3, soit 5,98 min pour `duration_gbt-v1`) **ou** (≥ 200 durées connues sur 24 h glissantes **et** \|biais moyen 24 h\| > 2 min), biais = prédit − réel. **Pourquoi**, mesuré sur les trajets réels 04/12/2024–28/02/2025 : la règle actuelle (MAE > seuil sans minimum) met ~40 % des cases en alerte en permanence (cases à 1–2 trajets) ; avec un minimum, la MAE **baisse** après le péage et ne détecte rien ; le PSI par case est gonflé par la petite taille des échantillons (médiane 0,16 sans dérive) ; le biais glissant 24 h est le signal net. Zone 0 (toutes zones), part des heures en alerte : avant les fêtes 28 % (le modèle sous-estime de 2,3–2,8 min les 11–13/12, pic de décembre), fêtes 31 %, **après le péage 96 %** (surestimation de 2,4–3 min sans interruption), suite 72 %. Le PSI reste une colonne d'information. Implémentée dans `compute_monitoring.py` (`alert` reste `false` si `mae` est null, T0.2) ; modèle 2 réentraîné sur la nouvelle définition (T3.3) | Hajar, 10/12 | ✅ |
| D-07 | Jobs streaming | Les jobs continus (rejeu, Bronze/Silver streaming, scoring) tournent comme services Docker dans `docker/compose.core.yml` (profil `streaming`) ; Airflow orchestre seulement les étapes batch | Manal, 13/12 | ✅ |
| D-08 | Pull requests | Pas de PR : chaque tâche est fusionnée dans `main` en local puis poussée. Les changements de contrat sont validés par les consommatrices (message ou appel) avant le push et notés dans le Journal. `main` reste protégée contre le force push et la suppression | Manal, 06/12 | ✅ |

#### Versions figées (D-01)

> Utilisées telles quelles dans `requirements.txt`, `docker/compose.core.yml` (M) et `docker/compose.ops.yml` (S). Un changement = une ligne dans le Journal.

| Composant | Version | Image Docker / paquet |
|---|---|---|
| Python | 3.11 · 3.10 dans l'image Spark | venv local (`requirements.txt`), Airflow · l'image Spark (Ubuntu 22.04) fournit 3.10.12 : les jobs Spark tournent entièrement dans le conteneur (T0.5) |
| Java | 17 | image Spark ; en local, 17 (21 fonctionne aussi) |
| Spark | 3.5.10 (Scala 2.12) | `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` · `pyspark==3.5.10` |
| Delta Lake | 3.3.3 | `delta-spark==3.3.3` · jar `io.delta:delta-spark_2.12:3.3.3` |
| Spark ↔ Kafka | 3.5.10 | jar `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10` (+ `spark-token-provider-kafka-0-10_2.12:3.5.10`, `kafka-clients:3.4.1`, `commons-pool2:2.11.1`) |
| JDBC PostgreSQL | 42.7.15 | jar `org.postgresql:postgresql:42.7.15` (dans l'image Spark) |
| Kafka (KRaft) | 3.9.2 | `apache/kafka:3.9.2` |
| Debezium (Kafka Connect) | 2.7.4.Final | `quay.io/debezium/connect:2.7.4.Final` |
| PostgreSQL | 16.16 | `postgres:16.16` |
| Airflow | 2.11.2 | `apache/airflow:2.11.2-python3.11` |
| MLflow | 2.22.4 | `ghcr.io/mlflow/mlflow:v2.22.4` · `mlflow==2.22.4` (client = serveur) |
| Great Expectations | 1.25.0 | `great-expectations[spark]==1.25.0` |
| Superset | 4.1.4 | `apache/superset:4.1.4` |
| Grafana | 12.4.16 | `grafana/grafana:12.4.16` |
| Rejeu 2025 (T1.3) | Python 3.11.16 · pyarrow 19.0.1 · psycopg 3.3.10 | `python:3.11.16-slim-bookworm` · `pyarrow==19.0.1` · `psycopg[binary]==3.3.10` (image `docker/replay/Dockerfile`) |

---

## 9. Rapport — répartition des sections (15–20 p.)

| Section | Auteur | Pages | Statut |
|---|---|---|---|
| 1. Problématique et contexte métier | M | 1–2 | 🔄 `docs/rapport/sections_1_3_8.md` |
| 2. Architecture : schéma, choix Lambda, limites | M | 3 | 🔄 `docs/rapport/sections_1_3_8.md` |
| 3. Ingestion, médaillon, qualité (GE), réconciliation | M | 3 | 🔄 `docs/rapport/sections_1_3_8.md` |
| 4. Analytics : cube Spark SQL | H | 2 | ⬜ |
| 5. ML : features, modèles, résultats, MLflow | H | 3–4 | ⬜ |
| 6. Orchestration et restitution (Airflow, Superset, Grafana) | S | 2 | ✅ `docs/rapport/sections_6_7.md` |
| 7. Gouvernance, sécurité et RGPD | S | 2 | ✅ `docs/rapport/sections_6_7.md` |
| 8. Limites et perspectives | M | 1 | 🔄 `docs/rapport/sections_1_3_8.md` |

---

## 10. Blocages et bugs ouverts

> Ce qui empêche d'avancer, et les bugs trouvés à l'intégration. On retire une ligne seulement quand c'est résolu (et on le note dans le Journal).

| Date | Tâche / bloc | Problème | Responsable | Résolu ? |
|---|---|---|---|---|
| 2026-12-21 | T3.1 → T2.6, T2.11 (H, S) | Ordre des étapes sur un environnement neuf : `train_classifier.py` lit `gold.monitoring_hourly`, qui n'existe qu'après `compute_monitoring.py` → échec (`gold.monitoring_hourly absente`). Ordre qui marche (testé) : modèle 1 → scoring → monitoring → modèle 2 → monitoring (remplit `risk_score`) → cube. **S : le DAG enchaîne modèle 1 → modèle 2 → scoring → monitoring** (à réordonner ; H confirme l'ordre). | H, S | ✅ 21/12 : ordre confirmé par H (Journal), DAG réordonné par S (T2.11) |

---

## 11. Journal (append-only)

> Une ligne par événement, la plus récente en bas. On n'édite pas les anciennes lignes.
> Format : `- AAAA-MM-JJ · Prénom · ID · statut · commit · note`

- 2026-12-06 · Manal · — · 🔄 · — · création du repo et de tasks.md
- 2026-12-06 · Manal · D-00 · ✅ · — · nouvelle répartition en trois blocs indépendants reliés par un contrat de tables
- 2026-12-06 · Manal · T0.2 · 🔄 · — · début du contrat (`spark/common/contracts.py`)
- 2026-12-06 · Manal · T0.2 · 🔄 en relecture par H et S · manal/T0.2-contrat · `contracts.py` + tests poussés sur la branche, 6 questions ouvertes envoyées à H et S (bloc T0.2)
- 2026-12-06 · Manal · R0 · 🔄 · manal/T0.2-contrat · contrat poussé ; sans retour, validé tel quel le 07/12 midi
- 2026-12-06 · Manal · T0.1 · 🔄 · 5f04153 · repo poussé, H et S invitées ; protection de `main` à faire ; numéros de tâche corrigés dans `.env.example` et le README
- 2026-12-06 · Manal · T0.1 · ✅ · ruleset 28870427 · dépôt public, `main` protégée : force push et suppression interdits
- 2026-12-06 · Manal · D-08 · ✅ · — · pas de pull request : fusion locale dans `main` puis push ; contrat validé par message avant push (§1, §2, §4 mis à jour)
- 2026-12-06 · Manal · T0.3 · 🔄 · — · début du script de téléchargement (branche `manal/T0.3-telechargement`)
- 2026-12-06 · Manal · T0.3 · ✅ · manal/T0.3-telechargement · `scripts/download_data.sh` idempotent, testé ; `.gitattributes` ajouté à la racine (`*.sh` en LF) : concerne aussi les scripts de H et S ; Airflow (S) doit avoir `bash` + `curl`
- 2026-12-06 · Manal · T0.4 · ✅ · manal/T0.4-versions · D-01 tranché (Spark 3.5.10, Delta 3.3.3, Kafka 3.9.2, Debezium 2.7.4, Postgres 16.16, Airflow 2.11.2, MLflow 2.22.4, GX 1.25.0, Superset 4.1.4, Grafana 12.4.16) ; `requirements.txt` commun à la racine : H et S l'utilisent pour leur venv et reprennent les tags d'images dans leurs compose
- 2026-12-06 · Manal · T0.5 · ✅ · manal/T0.5-compose · socle Docker (Postgres, Kafka KRaft, Connect + Debezium, Spark master + worker) testé, `spark-submit` Delta OK ; S : réseau `modelwatch` à déclarer par son nom dans `compose.ops.yml`, jobs Spark lancés par `docker exec` dans `spark-master`
- 2026-12-06 · Manal · D-01 · ✅ · manal/T0.5-compose · ajouts découverts en T0.5 : JDBC PostgreSQL 42.7.15 (+ dépendances du connecteur Kafka), Python 3.10.12 dans l'image Spark
- 2026-12-06 · Manal · T0.2 · ✅ · manal/T0.2-validation · contrat validé par H et S (6 propositions acceptées telles quelles), reporté au §2 et dans `contracts.py`
- 2026-12-06 · Manal · R0 · ✅ · manal/T0.2-validation · rendez-vous Contrat tenu : §2 relu et validé par H et S, `contracts.py` poussé
- 2026-12-06 · Manal · T1.1 · 🔄 · — · début du module partagé `spark/common` (branche `manal/T1.1-common`)
- 2026-12-06 · Manal · T1.1 · ✅ · manal/T1.1-common · `to_silver` commun batch/stream, 31 tests, testé sur oct. 2024 réel (2,66 % de rejets) ; branchement des deux chemins vérifié en T1.6 ; H : règle `montant_negatif` (annulations = doublons de trajets) à confirmer dans D-05
- 2026-12-06 · Manal · T1.2 · 🔄 · — · début de l'échantillon Silver (branche `manal/T1.2-echantillon`)
- 2026-12-06 · Manal · T1.2 · ✅ · manal/T1.2-echantillon · **H : l'échantillon Silver est prêt** (07–13/10/2024, 842 674 trajets, passe `check_schema`) ; procédure pour le générer toi-même dans la Trace de T1.2, envoi du dossier en secours
- 2026-12-06 · Manal · R1 · ✅ · manal/T1.2-echantillon · rendez-vous Échantillon atteint en avance (prévu le 08/12)
- 2026-12-06 · Hajar · T0.6 · 🔄 · — · début de l'exploration 2024 et du choix des features (branche `hajar/T0.6-exploration`)
- 2026-12-06 · Hajar · T0.6 · ✅ · hajar/T0.6-exploration · D-05 rempli (features connues au départ, `trip_distance` exclue) ; **M : `montant_negatif` confirmée**, 2 règles GE proposées (`vitesse_aberrante`, `trajet_immobile`) ; baseline paire de zones : MAE 5,66 min sur déc. 2024
- 2026-12-06 · Hajar · T1.7 · 🔄 · — · début de la baseline et du modèle 1 (branche `hajar/T1.7-modele1`)
- 2026-12-06 · Hajar · T1.7 · ✅ · hajar/T1.7-modele1 · `duration_gbt-v1` dans le registre MLflow local : MAE test 4,60 min contre 5,39 pour la baseline par paire de zones (−14,7 %, déc. 2024) ; aussi entraîné sur l'échantillon (−11,3 %)
- 2026-12-06 · Hajar · T1.8 · 🔄 · — · début du scoring et du monitoring batch (branche `hajar/T1.8-scoring-monitoring`)
- 2026-12-06 · Hajar · T1.8 · ✅ · hajar/T1.8-scoring-monitoring · `gold.predictions` et `gold.monitoring_hourly` sur l'échantillon (`lakehouse/sample/gold_*`), `check_schema` OK, idempotents ; S : étape « Scoring batch » à ajouter au DAG si M valide le §2.4 ; seuil d'alerte provisoire 5,98 min
- 2026-12-06 · Hajar · T2.6 · 🔄 · — · début du modèle 2 en avance, en attendant R2 (branche `hajar/T2.6-modele2`)
- 2026-12-07 · Hajar · D-03 · ✅ · hajar/T2.6-modele2 · modèle 2 entraîné sur une partie de 2025 (test postérieur) + pondération des classes ; cible si ≥ 10 durées connues l'heure suivante
- 2026-12-07 · Hajar · T2.6 · ✅ · hajar/T2.6-modele2 · `degradation_lr-v1` bat la règle de seuil (F1 0,670 contre 0,624, PR-AUC 0,726 contre 0,640) ; `risk_score` rempli dans `gold.monitoring_hourly` ; **⚠️ M, S : la MAE ne monte pas après le 05/01/2025, la dérive se voit dans le PSI et le biais (§10)**
- 2026-12-07 · Salma · T0.7 · 🔄 · salma/T0.7-compose-ops · `docker/compose.ops.yml` (Airflow, MLflow, Superset, Grafana + PostgreSQL de métadonnées), démarre seul ; URL dans le README ; **H : MLflow sur `http://mlflow:5000` depuis les conteneurs Spark (`http://localhost:5050` depuis l'hôte)**
- 2026-12-07 · Salma · T0.8 · 🔄 · salma/T0.8-mock-gold · `scripts/mock_gold.py` : tables de test `gold.*` dans `lakehouse/mock/`, au format du contrat, avec dérive simulée à partir du 05/01/2025
- 2026-12-09 · Hajar · T2.3 · 🔄 · hajar/T2.3-model-versions · `gold.model_versions` écrite depuis le registre MLflow ; `duration_gbt-v1` et `degradation_lr-v1` en production ; réentraînement sur Silver réel en attente de R2
- 2026-12-09 · Hajar · T2.7 · 🔄 · hajar/T2.7-cube · cube Spark SQL (`spark/gold/build_cube.py`, 10 niveaux, biais inclus) + 4 requêtes d'exemple dans `ml/cube_examples.md` (historique déc.–fév.) ; à relancer sur le réel à R3
- 2026-12-10 · Hajar · T4.3 · 🔄 · — · brouillon des sections 4–5 rédigé (hors Git) ; à compléter après R2/R3 et D-06
- 2026-12-10 · Hajar · D-06 · 🔄 proposé · hajar/T3.3-seuil · **M, S : à valider** — alerte = MAE > 5,98 min avec ≥ 30 durées, ou \|biais 24 h\| > 2 min avec ≥ 200 durées ; se déclenche 96 % des heures après le 05/01/2025 (toutes zones), contre 28 % avant les fêtes ; chiffres dans D-06
- 2026-12-10 · Hajar · T3.3 · 🔄 · hajar/T3.3-seuil · règle d'alerte implémentée et testée, non poussée avant validation de D-06
- 2026-12-10 · Hajar · D-06 · ✅ · hajar/T3.3-seuil · validé par M et S ; définition de `alert` au §2.3 (MAE avec ≥ 30 durées ou \|biais 24 h\| > 2 min avec ≥ 200 durées ; `false` si `mae` est null)
- 2026-12-10 · Hajar · T3.3 · 🔄 · hajar/T3.3-seuil · règle D-06 fusionnée ; monitoring recalculé ; `degradation_lr-v2` en production (F1 0,670, PR-AUC 0,723) ; **S : Grafana lit la colonne `alert` telle quelle (plus de « MAE > 5,98 » à recoder) ; `scripts/mock_gold.py` garde l'ancienne règle**
- 2026-12-10 · Hajar · T2.7 · 🔄 · hajar/T2.7-cube-d06 · cube et `ml/cube_examples.md` régénérés avec la règle D-06 et `degradation_lr-v2` ; à relancer sur le réel à R3
- 2026-12-10 · Hajar · T3.3 · 🔄 · hajar/T3.3-gbt-v2 · `duration_gbt-v2` prêt pour la démo (`candidate`, non promu) : sur 10–28/02, biais +2,15 → −0,33 min, MAE 4,24 → 3,43 ; heures en alerte 78 % → 2,1 %
- 2026-12-10 · Hajar · T2.7 · 🔄 · hajar/T3.3-gbt-v2 · requêtes Q2–Q4 du cube séparées par version (Q3 mélangeait v1 et v2) ; `ml/cube_examples.md` régénéré avec v2
- 2026-12-10 · Hajar · T2.3 · 🔄 · hajar/T2.3-blocage-r2 · blocage ajouté au §10 : R2 pas annoncée, T2.3–T2.5 et T2.7 attendent `silver.trips` réelle ; **M : date de R2 ?**
- 2026-12-10 · Hajar · T2.4 · 🔄 · — · début du scoring streaming (`ml/scoring/score_stream.py`), testé sur l'échantillon en attendant R2
- 2026-12-10 · Hajar · T2.4 · 🔄 · hajar/T2.4-score-stream · `score_stream.py` testé (échantillon + flux simulé du 05/01/2025, bascule de version en direct) ; **M : service Docker à ajouter (D-07)** ; reste à valider pendant le rejeu après R2
- 2026-12-13 · Manal · D-02 · ✅ · — · rejeu 15 % des trajets 2025 (`REPLAY_SAMPLE_RATE=0.15`, sélection déterministe) à ×600 (`REPLAY_SPEEDUP=600`), départ réglable (`REPLAY_START`), trié par heure d'arrivée
- 2026-12-13 · Manal · D-07 · ✅ · — · chaîne temps réel dans `docker/compose.core.yml` (profil `streaming`) ; Airflow orchestre seulement le batch
- 2026-12-13 · Manal · D-05 · ✅ · — · règles `vitesse_aberrante` (> 80 mph) et `trajet_immobile` (> 60 min et < 1 mph) acceptées, ajoutées en T1.5
- 2026-12-13 · Manal · — · ✅ · — · §2.4 : ligne « Scoring batch » (`ml/scoring/score_batch.py`, H) ajoutée ; **S : à prévoir dans le DAG**
- 2026-12-13 · Manal · T1.3 · 🔄 · manal/T1.3-rejeu · début du rejeu 2025 (PostgreSQL → Debezium → Kafka)
- 2026-12-13 · Manal · T1.3 · ✅ · manal/T1.3-rejeu · rejeu + Debezium OK : topic `modelwatch.public.trips_2025`, 1 057 916 trajets, arrêt/reprise sans doublon testé
- 2026-12-13 · Manal · T1.4 · ✅ · manal/T1.4-bronze · Bronze batch 11 148 511 lignes = fichiers ; Bronze streaming (service `bronze-stream`) sans perte ni doublon après redémarrage ; exigence « ingestion en flux » cochée
- 2026-12-13 · Manal · T1.5 · ✅ · manal/T1.5-great-expectations · suite GE + `quality/run_checks.py` (silver bloquant), 2,86 % de rejets sur Bronze 2024, quarantaine prête pour T1.6
- 2026-12-13 · Manal · D-05 · ✅ · manal/T1.5-great-expectations · `vitesse_aberrante` et `trajet_immobile` actives dans `to_silver` ; **H : relancer `spark/silver/build_sample.py` pour ton échantillon local (368 lignes en moins sur la semaine, 842 306)**
- 2026-12-13 · Manal · T1.6 · ✅ · manal/T1.6-silver · `silver.trips` batch (10 822 569 lignes 2024, GE bloquant avant écriture) + stream (MERGE sur trip_id, service `silver-stream`) ; arrêt/redémarrage sans perte ni doublon ; quarantaine alimentée
- 2026-12-13 · Manal · R2 · ✅ · manal/T1.6-silver · **R2 atteinte : `silver.trips` réelle** (`lakehouse/silver/trips`, batch 2024 + stream 2025) ; blocage §10 de H résolu ; **H : passer en `--source silver` ; ajouter `.option("skipChangeCommits", "true")` à la lecture en flux de `score_stream.py` (sinon arrêt « data update » à chaque relance du batch Silver) ; service `score-stream` prêt dans le profil `scoring`**
- 2026-12-13 · Manal · T4.1 · 🔄 · manal/T4.1-architecture · schéma d'architecture dans `docs/architecture/` (source + PNG + SVG), fait avant T2.1 pour le rendu demandé par la prof ; **S : confirmer la base de `serving` et D-04, puis envoyer à la prof le compose (core + ops) et le schéma** (répartition décidée par Manal le 13/12)
- 2026-12-13 · Salma · T1.9/T2.11 · 🔄 · 559182a · DAG `modelwatch_batch` + `modelwatch_publication` (echo si script absent, GE bloquant) ; reste le run vert dans l'UI
- 2026-12-13 · Salma · T1.10/T2.10 · 🔄 · 559182a · publication `serving`, 7 vues masquées < 10, rôles `mw_*` vérifiés à chaque publication ; reste le lancement dans le conteneur Spark
- 2026-12-13 · Salma · T1.11/T3.2 · ✅ · 559182a · catalogue généré depuis le contrat + `rgpd.md` ; **D-04 tranché** ; réponse à Manal (T4.1) : `serving` = base `modelwatch` d'ops-postgres, catalogue = YAML + HTML
- 2026-12-13 · Salma · T2.9 · 🔄 · 559182a · Grafana provisionné (source `mw_lecture` + dashboard temps réel) ; T2.8 : procédure Superset prête
- 2026-12-13 · Salma · T4.4 · ✅ · 559182a · sections 6–7 dans `docs/rapport/sections_6_7.md` (**M : pour l'assemblage**)
- 2026-12-13 · Salma · T2.8 · 🔄 · — · dashboard Superset créé par API + export ZIP ; `serving` de test sans Spark (`scripts/seed_serving_mock.sql`) ; fix `platform: linux/amd64` pour Superset sur Mac M1/M2
- 2026-12-14 · Manal · T1.6 · ✅ · manal/T2.1-reconcile · correctif : quarantaine streaming écrite par `MERGE` sur son contenu (plus de doublons si le checkpoint est recréé) ; rejeu complet testé
- 2026-12-14 · Manal · T2.1 · ✅ · manal/T2.1-reconcile · `gold.trips` réelle (10 930 287 lignes, frontière 01/01/2025) + `dim.zones` (265 zones) ; idempotence : relance et rejeu complet → 0 · 0 · 0, version Delta inchangée ; **H : `dim.zones` disponible pour le cube ; S : `spark/gold/reconcile.py` est dans `main`, l'étape Gold du DAG n'est plus un `echo`**
- 2026-12-14 · Manal · T2.2 · ✅ · manal/T2.2-robustesse · rejeu complet janvier–février 2025 ; `docker kill` en plein micro-lot puis veille de 7 h 30 : ni perte ni doublon dans Silver ; taux de rejet 2025 2,69 % ; quarantaine streaming corrigée (événements renvoyés par Debezium) ; `gold.trips` = 11 852 033 lignes jusqu'au 28/02/2025 ; **H : Gold et Silver contiennent maintenant tout janvier–février 2025 (période de dérive incluse)**
- 2026-12-14 · Manal · — · ✅ · manal/T2.2-robustesse · §2.4 : ligne « Compactage des fichiers du streaming » (`spark/silver/compact.py`) ajoutée ; **S : étape facultative du DAG, après la réconciliation Gold** (275 → 1 fichier sur Bronze stream)
- 2026-12-14 · Manal · T4.1 · 🔄 · manal/T4.1-schema-final · schéma d'architecture définitif : cases `serving` (base `modelwatch` d'ops-postgres) et catalogue (YAML + HTML, `rgpd.md`) remplies avec les réponses de S ; **S : le schéma (`docs/architecture/architecture.png`) est prêt à envoyer à la prof avec les deux compose**
- 2026-12-20 · Hajar · T2.4 · 🔄 · hajar/T2.4-skip-change-commits · `skipChangeCommits` ajouté à `score_stream.py` (demande de M) ; reste le test sur la vraie Silver
- 2026-12-20 · Hajar · T2.3 · 🔄 · hajar/T2.4-skip-change-commits · registre copié sur le serveur MLflow de S (mêmes numéros de version, alias `production`) ; **M : ajouter `MLFLOW_TRACKING_URI=http://mlflow:5000` à `.env.example`** (le DAG passe par `spark-master`, qui lit `.env`)
- 2026-12-20 · Hajar · T1.8 · ✅ · main · échantillon reconstruit avec `build_sample.py` (842 306 trajets, demande de M du 13/12) ; tables Gold d'échantillon du bloc H régénérées depuis le serveur MLflow (MAE 4,111, 570 cases en alerte, `check_schema` OK)
- 2026-12-20 · Hajar · T2.5 · 🔄 · — · début du monitoring réel : `silver.trips` et `dim.zones` de M installées et vérifiées (11 852 033 trajets, `trip_id` unique)
- 2026-12-20 · Hajar · T2.3 · ✅ · hajar/T2.5-monitoring-reel · v1 validé sur la vraie Silver (test 18–31/12 : MAE 4,62, RMSE 7,28) ; en production dans le registre et dans `gold.model_versions`
- 2026-12-20 · Hajar · T2.4 · 🔄 · hajar/T2.5-monitoring-reel · tout le flux 2025 de Silver noté par `score_stream.py` (1 029 464 trajets, checkpoint prêt pour le service) ; reste à le voir pendant un rejeu
- 2026-12-20 · Hajar · T2.5 · ✅ · hajar/T2.5-monitoring-reel · monitoring réel : dérive visible après le 05/01/2025 (alertes zone 0 : 27,5 % → 96,4 %, biais −2,07 → +2,71 min) ; v2 sur février : biais −0,30, alertes 3 %
- 2026-12-20 · Hajar · R3 · ✅ · hajar/T2.5-monitoring-reel · **R3 atteinte : `gold.predictions`, `gold.monitoring_hourly`, `gold.model_versions` réelles** dans `lakehouse/gold/` ; **S : ces tables sont sur ma machine (le lakehouse n'est pas dans Git) : je t'envoie un zip pour `publish_serving.py --source gold`, ou on publie depuis mon poste**
- 2026-12-20 · Hajar · T2.7 · ✅ · hajar/T2.5-monitoring-reel · cube sur les tables réelles avec `dim.zones` ; `ml/cube_examples.md` régénéré depuis le réel
- 2026-12-20 · Hajar · T4.3 · ✅ · hajar/T4.3-rapport · sections 4–5 + figure 1 dans `docs/rapport/`, chiffres réels ; **M : prêtes pour l'assemblage (T4.2)**
- 2026-12-21 · Manal · T3.1 · 🔄 · manal/T3.1-bout-en-bout · procédure de lancement écrite dans le README et suivie dans un clone propre : étapes 1–4 (données, socle, batch, temps réel) OK avec les mêmes chiffres ; étape 5 (ML) OK après 2 corrections ; README corrigé (mémoire, arrêt du temps réel, ordre, durée, « En cas de problème ») ; `MLFLOW_TRACKING_URI` ajouté à `.env.example` (demande de H) ; **H et S : 2 bugs au §10** (chargement du modèle avec le serveur MLflow ; ordre modèle 2 / monitoring, aussi dans le DAG) ; reste la partie S
- 2026-12-21 · Hajar · T2.4 · 🔄 · hajar/T2.4-chargement-cluster · bug de M corrigé : modèle MLflow téléchargé dans un dossier partagé (`lakehouse/_tmp/mlflow`) au lieu du `/tmp` du driver ; testé en mode cluster (scoring MAE 4,111, monitoring 570 alertes, identiques) ; l'`ERROR mlflow-artifacts` à l'enregistrement est sans effet (MLflow réessaie par `dfs_tmpdir`)
- 2026-12-21 · Hajar · T2.6 · ✅ · hajar/T2.4-chargement-cluster · **ordre confirmé sur un environnement neuf** : modèle 1 → scoring → monitoring → modèle 2 → monitoring (remplit `risk_score`) → cube. Le modèle 2 apprend sur `gold.monitoring_hourly`, qui doit exister. Une fois les modèles enregistrés, un passage normal du DAG = scoring → monitoring → cube (les entraînements ne sont relancés que pour un réentraînement). **S : réordonner le DAG**
- 2026-12-21 · Hajar · — · ✅ · hajar/T2.4-chargement-cluster · §10 : lignes « R2 pas annoncée » (résolue le 13/12), « D-06 » (résolue le 10/12) et « `load_spark_model` » (corrigée) retirées
- 2026-12-21 · Salma · T2.11 · 🔄 · main · DAG réordonné (bug §10 de T3.1, ordre confirmé par H) : modèle 1 → scoring → monitoring → modèle 2 → monitoring (`risk_score`) → cube → publication ; paramètre `training_grid` (quick/smoke), délai des entraînements porté à 8 h ; testé avec `dag.test` et Spark simulé ; reste le run vert dans l'UI
- 2026-12-21 · Hajar · T2.4 · ✅ · hajar/T3.3-rejeu-direct · prédictions en continu pendant un vrai rejeu (Kafka, Debezium, lakehouse séparé `_live`) : 67 385 trajets rejoués → 65 129 notés, 0 doublon ; promotion de v2 en direct → bascule sans redémarrage ; reprise après arrêt sans rien refaire
- 2026-12-21 · Hajar · T3.3 · ✅ · hajar/T3.3-rejeu-direct · scénario joué sur la chaîne réelle : alerte toutes zones allumée avec v1 (24/24 h le 04/01), promotion de v2, alerte éteinte (1/24 h les 06–07/01) ; réglages pour la répétition dans la trace ; **S : écrans Grafana et Superset**
- 2026-12-21 · Salma · T1.10/T2.10 · 🔄/✅ · main · publication des tables Gold réelles (`publish_serving.py --source gold`) : 230 276 lignes de monitoring, 04/12/2024 → 28/02/2025 ; contrôles du script passés sur ops-postgres (`mw_lecture` limité aux vues, aucune cellule < 10 trajets)
- 2026-12-21 · Salma · T2.9/T4.4 · 🔄 · main · Grafana vérifié sur les données réelles, captures et lignage ajoutés aux sections 6–7 ; alerte presque continue dès le 02/01 (fêtes + péage) ; restent les captures Superset et DAG
- 2026-12-21 · Salma · T1.10 · ✅ · main · `modelwatch_publication` vert dans Airflow sur les tables Gold réelles, relancé après une première publication à la main ; 1er essai arrêté faute de mémoire (code 137) : arrêter Kafka, Connect et MLflow avant de publier avec 8 Go
- 2026-12-21 · Salma · T2.8/T4.4 · 🔄/✅ · main · dashboard Superset recréé par `superset_setup.py` sur les données réelles, rendu vérifié ; captures Superset et Airflow dans les sections 6–7 ; lancement du script : `docker exec -i modelwatch-ops-superset-1 python - < dashboards/superset/superset_setup.py` ; **reste T2.11 : run complet de `modelwatch_batch` dans l'UI**
- 2026-12-22 · Manal · T3.1 · ✅ · manal/T3.1-partie-S · R4 atteint : procédure du README (étapes 1–6) suivie dans un clone propre ; `modelwatch_batch` vert de bout en bout (grille `smoke`), `serving` publié, dashboard Superset créé, Grafana OK ; **S : ce run vaut test de T2.11, il reste ta capture dans `docs/`**
- 2026-12-22 · Manal · T4.2 · 🔄 · manal/T4.2-rapport · brouillon des sections 1–3 et 8 (`docs/rapport/sections_1_3_8.md`) ; reste relecture, assemblage et PDF
- 2026-12-23 · Salma · T0.7/T1.9/T2.8 · ✅ · main · validées par le test de M du 22/12 (T3.1) : services ops démarrés depuis un clone propre, `modelwatch_batch` vert de bout en bout, dashboard Superset recréé sur une installation propre
- 2026-12-23 · Salma · T0.8 · ✅ · main · `mock_gold.py` lancé en Delta dans le conteneur Spark, `check_schema` OK sur les 3 tables
- 2026-12-23 · Salma · T2.11 · ✅ · main · run complet de `modelwatch_batch` vert dans l'UI (21/12, échantillon, grille `smoke`), capture dans `docs/rapport/figures/airflow_run_vert.jpg` ; reste T2.9 : voir les panneaux Grafana bouger pendant un rejeu
- 2026-12-23 · Salma · T2.9 · ✅ · main · Grafana validé sur les données réelles (alerte sur la semaine du 05/01/2025) ; limite : pas testé pendant un rejeu en direct, lag Kafka non affiché ; M et H informées
- 2026-12-23 · Manal · T4.2 · 🔄 · manal/T4.2-rapport · rapport complet assemblé en LaTeX (`docs/rapport/latex/`), 24 pages ; **H et S : relire vos chapitres (4–5, 6–7), texte resserré**
- 2026-12-27 · Manal · T4.2 · 🔄 · manal/T4.2-rapport · révision selon l'encadrante : chapitre configuration, architecture TikZ décrite, évaluations comparées et interprétées, figures redessinées, 25 pages ; **H : relire les chapitres 5–6 ; S : relire les chapitres 7–8 (nouvelle numérotation)**
- 2026-12-27 · Manal · T4.2 · 🔄 · manal/T4.2-rapport · mise en page : figures sans flèches sur les blocs, paragraphes sans retrait, bibliographie sur sa page, plus de vides en bas de page ; 27 pages
- 2026-12-27 · Manal · T4.2 · 🔄 · manal/T4.2-rapport · captures de H (`docs/screens/`) intégrées, sections 7.3–7.4 décrivant les nouveaux tableaux de bord ; résumé/abstract enrichis ; 27 pages ; **S et H : relire 7.3–7.4**
- 2026-12-27 · Manal · T4.2 · 🔄 · manal/T4.2-rapport · dates d'exécution retirées du texte ; captures en cadre MacBook ; 27 pages
- 2026-12-27 · Manal · T4.2 · 🔄 · manal/T4.2-rapport · rapport renommé `docs/rapport/Rapport_ModelWatch.pdf` (sources `latex/Rapport_ModelWatch.tex`) ; captures en fenêtres arrondies ; espaces des titres fixes ; 28 pages
- 2026-12-28 · Manal · T4.2 · 🔄 · manal/T4.2-rapport · dépôt nettoyé avant envoi au prof : brouillons `docs/rapport/sections_*.md` et images non utilisées par le rapport supprimés (dont celles de H et S), `architecture.pdf` retiré ; **H et S informées**
- 2026-12-28 · Manal · T4.1 · ✅ · manal/T4.6-readme · schéma intégré au rapport (fig. 2.1) et aux slides (diapo 5)
- 2026-12-28 · Manal · T4.2 · ✅ · 2dd3629 · rapport fusionné dans `main` (`docs/rapport/Rapport_ModelWatch.pdf`), relu par H et S
- 2026-12-28 · Manal · T4.6 · ✅ · manal/T4.6-readme · README final : livrables, architecture, prérequis, lancement, démo, structure du dépôt
- 2026-12-28 · Manal · T4.7 · 🔄 · manal/T4.6-readme · `docs/contributions.md` rédigée ; **H et S : relire votre partie et dater la validation**
- 2026-12-28 · Manal · §7 · — · manal/T4.6-readme · exigences cochées : DAG + MLflow, Superset, Grafana, catalogue/sécurité/RGPD, Docker Compose, repo Git, rapport
- 2026-12-28 · Manal · T4.7 · ✅ · manal/T4.7-contribution · `docs/contributions.md` validée par M, H et S (27/12) ; exigence « fiche de contribution » cochée au §7
- 2026-12-28 · Manal (pour Hajar) · T4.5 · ✅ · 30199e3 · présentation (11 diapos) et vidéo de la démo dans `docs/soutenance/` ; exigence « soutenance » cochée au §7 : **toutes les exigences du cahier des charges sont couvertes**
