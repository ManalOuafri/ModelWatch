# Fiche de contribution — ModelWatch

Projet du module **Processus décisionnel** (EMSI, filière IA et Data Science, 4ᵉ année),
encadré par Pr. MDARBI Fatima Ezzahra.

Le projet a été découpé en **trois blocs indépendants**, chacun sous la responsabilité d'une
seule personne de bout en bout. Les blocs communiquent par un **contrat de tables** écrit en code
(`spark/common/contracts.py`) : chacune a pu avancer sur des données au format du contrat avant
que les vraies tables existent. Cette fiche est tirée du suivi du projet ([`tasks.md`](../tasks.md) :
tableau de bord, traces des tâches et journal) et de l'historique Git.

## OUAFRI Manal — bloc Données

**Responsabilité** : tout le chemin de la donnée, de la source à la table Gold réconciliée.

| Domaine | Travail réalisé | Tâches |
|---|---|---|
| Mise en place | dépôt Git et protection de `main`, contrat des tables, versions figées de la stack, script de téléchargement des données TLC | T0.1–T0.4 |
| Socle Docker | `docker/compose.core.yml` : PostgreSQL, Kafka (KRaft), Kafka Connect + Debezium, Spark + Delta Lake | T0.5 |
| Code partagé | module `spark/common` (nettoyage, durée, identifiant salé, contrôle de schéma), échantillon de test | T1.1, T1.2 |
| Ingestion | rejeu des trajets 2025 dans PostgreSQL, connecteur Debezium vers Kafka, Bronze batch et streaming | T1.3, T1.4 |
| Qualité et Silver | suite Great Expectations bloquante, quarantaine, Silver batch et streaming | T1.5, T1.6 |
| Gold | réconciliation des deux chemins par `MERGE` Delta, test d'idempotence | T2.1 |
| Robustesse | redémarrages, checkpoints, livraison « au moins une fois » sans doublon | T2.2 |
| Intégration | test de bout en bout depuis un clone propre du dépôt | T3.1 |
| Livrables | schéma d'architecture, README final, assemblage et mise en forme du rapport LaTeX, cette fiche | T4.1, T4.2, T4.6, T4.7 |

- **Rapport** : introduction, chapitres 1 à 4 (contexte, architecture, configuration, données),
  chapitre 9 (limites et perspectives), conclusion ; assemblage de l'ensemble en LaTeX.
- **Soutenance** : diapositives 2 à 4 (problème, solution, socle de données).

## BENHIMA Hajar — bloc ML et monitoring

**Responsabilité** : les modèles, leur évaluation et la mesure de leur dégradation.

| Domaine | Travail réalisé | Tâches |
|---|---|---|
| Exploration | analyse des données 2024, choix des features | T0.6 |
| Modèle 1 | baseline et régression GBT de la durée, suivi MLflow, réentraînement sur Silver réel, registre | T1.7, T2.3 |
| Scoring | scoring batch et streaming vers `gold.predictions` | T1.8, T2.4 |
| Monitoring | MAE, biais et PSI par heure et par zone, versions des modèles | T1.8, T2.5 |
| Modèle 2 | classification du risque de dégradation, gestion du déséquilibre des classes | T2.6 |
| Analyse | cube Spark SQL et requêtes d'exemple | T2.7 |
| Décision | seuil métier et règle d'alerte fondée sur le biais, réentraînement de la version 2, scénario de démo | T3.3 |
| Restitution | refonte des tableaux de bord Superset et Grafana (recommandation, qualité des données, comparaison des versions) | T2.8, T2.9 (refonte) |
| Livrables | sections cube et machine learning du rapport, assemblage des diapositives, vidéo de la démo | T4.3, T4.5 |

- **Rapport** : chapitres 5 (cube Spark SQL) et 6 (machine learning, évaluation, MLflow).
- **Soutenance** : diapositives 5 à 7 (architecture, voyage d'une donnée, modèles) et
  assemblage de la présentation ; enregistrement de la vidéo de démonstration.

## CHAIR Salma — bloc Plateforme et restitution

**Responsabilité** : orchestration, publication des résultats, tableaux de bord et gouvernance.

| Domaine | Travail réalisé | Tâches |
|---|---|---|
| Plateforme | `docker/compose.ops.yml` : Airflow, MLflow, Superset, Grafana | T0.7 |
| Données de test | générateur des tables `gold.*` au format du contrat | T0.8 |
| Orchestration | DAG Airflow de toute la chaîne batch, puis exécution complète réussie | T1.9, T2.11 |
| Publication | copie des tables Gold vers PostgreSQL, vues masquées (< 10 trajets) | T1.10 |
| Restitution | premiers tableaux de bord Superset (décisions) et Grafana (temps réel) | T2.8, T2.9 |
| Sécurité | rôles PostgreSQL, Superset et Grafana, gestion des secrets | T2.10 |
| Gouvernance | catalogue de métadonnées généré depuis le contrat, lignage, politique RGPD | T1.11, T3.2 |
| Livrables | sections orchestration et gouvernance du rapport, captures des tableaux de bord | T4.4 |

- **Rapport** : chapitres 7 (orchestration et restitution) et 8 (gouvernance, sécurité, RGPD).
- **Soutenance** : diapositives 8 à 10 (surveillance, décisions, démonstration).

## Travail commun

- définition du sujet, des indicateurs et des décisions du responsable MLOps ;
- relecture et validation du contrat des tables par les trois membres ;
- rendez-vous d'intégration réguliers, décisions consignées dans `tasks.md` ;
- relecture croisée du rapport ;
- diapositives d'ouverture et de conclusion.

## Activité Git

Commits sur l'ensemble des branches, au 28/12/2026 (`git shortlog -sn --all`, les deux noms
Git de Salma additionnés) :

| Membre | Commits |
|---|---|
| BENHIMA Hajar | 44 |
| OUAFRI Manal | 42 |
| CHAIR Salma | 15 |


## Validation

Chaque membre confirme que cette fiche décrit fidèlement sa contribution.

| Membre | Validé le |
|---|---|
| OUAFRI Manal | 27/12/2026 |
| BENHIMA Hajar | 27/12/2026 |
| CHAIR Salma | 27/12/2026 |
