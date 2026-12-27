<!-- Rapport ModelWatch — sections 1, 2, 3 et 8 (T4.2, Manal OUAFRI). Assemblées avec sections_4_5.md (H) et sections_6_7.md (S).
     Chiffres : tasks.md (Traces T0.3–T0.5, T1.1–T1.6, T2.1, T2.2, T3.1 ; décisions D-01, D-02, D-07). -->

## 1. Problématique et contexte métier

### 1.1 Le problème : un modèle qui se dégrade sans bruit

Une compagnie de taxis new-yorkaise affiche à ses clients, au moment de la prise en charge, une estimation de la durée du trajet. Cette estimation vient d'un modèle de machine learning entraîné sur l'historique des courses. Un tel modèle n'est juste que tant que le monde ressemble à ses données d'entraînement : un changement de réglementation, de trafic ou de comportement des clients suffit à le rendre faux, et rien ne le signale. Le modèle continue de répondre, ses prédictions ont toujours l'air plausibles, et l'erreur ne se voit qu'après coup, quand les clients se plaignent.

Le cas étudié est réel : le **péage de congestion de Manhattan**, en vigueur depuis le **05/01/2025**, a modifié le trafic au sud de la 60e rue. Un modèle entraîné sur l'automne 2024 n'en sait rien.

**ModelWatch** est la plateforme qui surveille ce modèle en continu. Elle compare chaque prédiction à la durée réelle dès que le trajet se termine, mesure l'erreur et la dérive des données heure par heure et zone par zone, anticipe la dégradation avec un second modèle, et alerte le responsable MLOps avant que l'erreur ne dépasse un seuil métier.

### 1.2 Utilisateur et décisions

L'utilisateur est le **responsable MLOps** de la compagnie. ModelWatch ne prend aucune décision à sa place ; il lui donne, pour chaque décision, l'indicateur qui la fonde :

| Indicateur (KPI) | Décision du responsable MLOps |
|---|---|
| MAE / RMSE par version, zone et heure | promouvoir une nouvelle version du modèle |
| Dérive des données (PSI) | examiner un changement de trafic |
| Risque de dégradation (modèle 2) | planifier un réentraînement |
| Erreur au-delà du seuil métier (alerte) | suspendre le modèle |

Le seuil métier est fixé à 1,3 fois la MAE de test de la version en production (décision D-06, §5.4) : au-delà, l'estimation affichée n'est plus utile au client.

### 1.3 Données

| Source | Contenu | Volume | Rôle |
|---|---|---|---|
| NYC TLC Yellow Taxi, oct.–déc. 2024 | trajets réels (fichiers Parquet) | 11 148 511 lignes | chemin **batch** : historique, entraînement, référence de la dérive |
| NYC TLC Yellow Taxi, janv.–fév. 2025 | trajets réels rejoués dans l'ordre chronologique | 1 057 916 trajets (15 %) | chemin **temps réel** : simulation de la production |
| Référentiel des zones TLC | 265 zones, arrondissement | 265 lignes | dimension |
| Prédictions | prédiction, durée réelle, version du modèle | une ligne par trajet noté | base du monitoring |

Les données sont publiques (Taxi & Limousine Commission de New York) et téléchargées par `scripts/download_data.sh` depuis le site officiel ; elles ne sont pas versionnées. Les trajets de 2025 ne sont pas lus comme des fichiers : ils sont réinsérés un par un dans une base PostgreSQL, comme le ferait le système de réservation de la compagnie, puis captés en continu (§3.2). La frontière entre les deux périodes, le 01/01/2025, place la dérive réelle du 05/01 dans la partie temps réel.

### 1.4 Objectifs et organisation

Le projet répond au cahier des charges du module *Processus décisionnel BigData* : ingestion en flux par CDC, lakehouse Delta Lake en médaillon, contrôle qualité par Great Expectations, architecture Lambda avec réconciliation, cube Spark SQL, au moins un modèle Spark MLlib suivi dans MLflow, orchestration Airflow, tableaux de bord Superset et Grafana, gouvernance et RGPD, le tout déployable en local avec Docker Compose.

L'équipe s'est organisée en **trois blocs indépendants**, chacun sous la responsabilité d'une seule personne, de bout en bout :

| Bloc | Responsable | Contenu | Sections |
|---|---|---|---|
| Données | Manal OUAFRI | infrastructure socle, ingestion batch et CDC, Bronze, Silver, Great Expectations, réconciliation Gold | 1–3, 8 |
| ML et monitoring | Hajar BENHIMA | features, modèles 1 et 2, scoring, MAE / PSI, MLflow, cube Spark SQL | 4–5 |
| Plateforme et restitution | Salma CHAIR | services ops, Airflow, publication, Superset, Grafana, sécurité, catalogue, RGPD | 6–7 |

Les blocs ne communiquent que par des **tables dont le schéma est fixé dès le premier jour** (§2.4). Chacune a pu avancer sur des données au format du contrat avant que les vraies tables existent, puis brancher le réel à des rendez-vous d'intégration datés. Le suivi (tâches, décisions, journal daté de chaque étape) est tenu dans le fichier `tasks.md` du dépôt.

## 2. Architecture

### 2.1 Vue d'ensemble

![Architecture de ModelWatch](../architecture/architecture.png)

*Figure : architecture de ModelWatch. Chemin batch en bleu, chemin temps réel en orange, pilotage (Airflow, MLflow) en pointillés. Source : `docs/architecture/architecture.dot`.*

L'architecture est de type **Lambda**, organisée en **médaillon** (Bronze → Silver → Gold) sur **Delta Lake**. Elle se lit de gauche à droite :

1. **Sources** : Parquet TLC 2024 et référentiel des zones.
2. **Ingestion** : le chemin batch lit les Parquet avec Spark ; le chemin temps réel rejoue les trajets 2025 dans PostgreSQL, les capte avec Debezium (CDC) et les publie dans Kafka, d'où Spark Structured Streaming les lit.
3. **Bronze** : une seule table, données brutes sans perte, avec leur lignage (fichier source ou offset Kafka).
4. **Silver** : le même code de nettoyage pour les deux chemins, une suite Great Expectations à l'entrée, une quarantaine pour les rejets.
5. **Gold** : réconciliation des deux chemins par un `MERGE` Delta, puis les tables produites par le ML (prédictions, monitoring horaire, versions de modèles) et le cube.
6. **Modèles** : modèle 1 (durée du trajet) et modèle 2 (risque de dégradation), suivis dans le registre MLflow ; scoring en batch et en continu.
7. **Restitution** : les agrégats de Gold sont publiés dans PostgreSQL (schéma `serving`), lus par Superset (décisions) et Grafana (temps réel).

Airflow orchestre les étapes batch ; les jobs continus tournent comme services Docker (§2.5).

### 2.2 Pourquoi une architecture Lambda

Les deux chemins répondent à deux besoins différents :

- **le batch** traite un historique volumineux, déjà complet et figé : c'est sur lui qu'on entraîne le modèle et qu'on calcule la référence de la dérive. Il peut être recalculé entièrement, et un contrôle qualité bloquant y a un sens : si une règle échoue, rien ne part en aval ;
- **le temps réel** traite les trajets au fil de l'eau : le monitoring doit voir l'erreur monter dans l'heure, pas le lendemain.

Une architecture **Kappa** (tout passe par Kafka, l'historique compris) aurait évité de maintenir deux chemins. Elle a été écartée : elle oblige à réinjecter 11 millions de trajets historiques dans Kafka à chaque retraitement, ce qu'un poste de développement ne supporte pas, et l'entraînement des modèles reste de toute façon un traitement batch. Le cahier des charges demandait d'ailleurs explicitement deux chemins et leur réconciliation.

### 2.3 Les limites de Lambda et nos réponses

La critique classique de Lambda porte sur trois points. Chacun a reçu une réponse dans le projet :

| Limite de Lambda | Réponse de ModelWatch |
|---|---|
| **Logique dupliquée** : deux codes qui doivent produire le même résultat, et qui divergent | Un **module unique `spark/common`** (nettoyage, calcul de la durée, identifiant, règles de qualité) appelé par le batch et le streaming : `to_silver()` est le seul point d'entrée des deux chemins (§3.3) |
| **Réconciliation** : un même trajet peut arriver par les deux chemins, ou deux fois par le même | **Identifiant stable** (hachage salé des champs du trajet), **frontière** au 01/01/2025 et **`MERGE` Delta idempotent** : rejouer un événement ne double aucun KPI (§3.5) |
| **Exploitation** : deux chaînes à surveiller et à relancer | Jobs continus sous forme de services Docker qui reprennent seuls par leurs checkpoints (§3.6) ; chaîne batch dans un seul DAG Airflow (§6.2) |

Une limite demeure : les deux chemins n'ont pas la même latence de qualité. Le contrôle Great Expectations est bloquant en batch, mais en flux il ne peut pas arrêter la chaîne ; il écarte les lignes en quarantaine et se vérifie après coup (§3.4).

### 2.4 Le contrat entre les blocs

Le choix d'organisation (§1.4) est aussi un choix d'architecture. Les schémas des tables partagées (`silver.trips`, `gold.trips`, `dim.zones`, `gold.predictions`, `gold.monitoring_hourly`, `gold.model_versions`) sont écrits une seule fois, en code, dans `spark/common/contracts.py`. Tout job qui lit ou écrit une de ces tables appelle `check_schema()`, qui échoue avec un message clair si une colonne manque, change de type ou contient des nulls interdits. Les conventions sont communes : fuseau `America/New_York`, durées en minutes, zones 1–265 (0 = toutes zones), version de modèle `<nom>-v<n>`.

Chaque étape batch a de plus un **point d'entrée standard** : un script idempotent, qui sort avec un code non nul en cas d'erreur. Le DAG Airflow a ainsi pu être écrit avant les jobs des autres blocs (§6.2). Les schémas validés le premier jour n'ont pas changé ensuite ; la définition de la colonne `alert` a été précisée une fois (D-06), après validation par les trois membres.

### 2.5 Déploiement

Toute la plateforme tourne en local, dans deux fichiers Docker Compose qui partagent un réseau Docker `modelwatch` et le dossier `lakehouse/` (tables Delta) :

| Fichier | Services | Usage |
|---|---|---|
| `docker/compose.core.yml` | PostgreSQL (source CDC), Kafka (KRaft), Kafka Connect + Debezium, Spark master + worker | socle, toujours démarré |
| — profil `streaming` | rejeu 2025, `bronze-stream`, `silver-stream` | lancé seulement pour le temps réel |
| — profil `scoring` | `score-stream` | lancé quand un modèle est en production |
| `docker/compose.ops.yml` | Airflow, MLflow, Superset, Grafana, PostgreSQL ops (métadonnées + schéma `serving`) | plateforme de restitution, démarre seule |

Trois décisions encadrent ce déploiement :

- **Versions figées (D-01)** : branches éprouvées Spark 3.5.10, Delta Lake 3.3.3, Kafka 3.9.2, Debezium 2.7.4, Airflow 2.11.2, MLflow 2.22.4, Great Expectations 1.25.0, Superset 4.1.4, Grafana 12.4.16 ; chaque image est épinglée, aucune n'est en `latest`. Spark 4, Airflow 3 et MLflow 3 ont été écartés : trop récents pour un projet au calendrier aussi court.
- **Charge maîtrisée (D-02)** : le rejeu porte sur 15 % des trajets 2025 (sélection déterministe), accéléré 600 fois (une heure de données en 6 secondes, janvier et février en 2 h 20 environ). Les services lourds sont dans des profils qu'on ne démarre qu'au besoin.
- **Jobs continus hors d'Airflow (D-07)** : un job de streaming ne se termine jamais, ce qui ne correspond pas au modèle de tâche d'Airflow. Ces jobs sont des services Docker, redémarrés automatiquement, qui reprennent là où ils s'étaient arrêtés.

Aucun secret n'est versionné : mots de passe, clés de session et sel de l'identifiant sont lus dans un fichier `.env`, dont seul le modèle sans valeurs (`.env.example`) est dans le dépôt.

## 3. Ingestion, médaillon, qualité et réconciliation

### 3.1 Chemin batch : des Parquet à Bronze

`scripts/download_data.sh` récupère les cinq fichiers Parquet et le référentiel des zones (306 Mo, environ 2 minutes). Il est idempotent : un fichier déjà présent et valide n'est pas retéléchargé. Chaque fichier est écrit sous un nom temporaire puis renommé, et son format est vérifié, pour qu'un téléchargement interrompu ne laisse jamais un fichier tronqué.

`spark/bronze/ingest_batch.py` charge les trois mois de 2024 dans la table Delta `bronze.trips`, **sans aucune transformation** : les 20 colonnes TLC gardent leur nom et leur type d'origine. Seules s'ajoutent des colonnes techniques : la source (`batch` ou `stream`), l'heure d'ingestion et le lignage (fichier d'origine pour le batch ; offset Kafka, opération CDC et identifiant de rejeu pour le flux). Résultat : **11 148 511 lignes**, exactement le nombre déclaré dans les métadonnées des trois Parquet, en 2 min 20. Une relance remplace la partition batch au lieu d'ajouter des lignes.

Garder Bronze brut permet de reconstruire Silver si une règle de nettoyage change, sans retélécharger les données. Le cas s'est produit : deux règles proposées après l'exploration des données (§5.1) ont été ajoutées à Silver, qui a été recalculée depuis Bronze.

### 3.2 Chemin temps réel : rejeu et capture des changements (CDC)

**Rejeu.** Pour simuler la production, `ingestion/replay/replay.py` réinsère les trajets de janvier et février 2025 dans une table PostgreSQL `trips_2025`, **dans l'ordre de leur heure d'arrivée** : un trajet est enregistré par le système de la compagnie quand il se termine, pas quand il commence. Le rejeu conserve 15 % des trajets (sélection déterministe : relancer donne les mêmes trajets), soit **1 057 916 trajets**, à une vitesse 600 fois plus rapide que le temps réel. Chaque trajet a un identifiant de rejeu unique ; le rejeu reprend après un arrêt sans réinsérer ce qui l'a déjà été.

**Capture.** Debezium, déployé dans Kafka Connect, lit le journal de transactions de PostgreSQL (WAL, en mode `logical`) et publie chaque insertion dans le topic Kafka `modelwatch.public.trips_2025`. La source n'a pas à être modifiée pour être captée : c'est l'intérêt du CDC par rapport à une interrogation périodique de la table. La configuration du connecteur est versionnée dans `ingestion/connectors/` et enregistrée automatiquement par l'API de Kafka Connect au démarrage ; son mot de passe est lu dans l'environnement, jamais écrit dans le fichier.

**Bronze en flux.** `spark/bronze/ingest_stream.py` lit le topic avec Spark Structured Streaming et écrit dans la même table `bronze.trips`, partition `stream`. Une difficulté est apparue ici : Debezium transmet les horodatages PostgreSQL sans fuseau comme des microsecondes « comme si c'était de l'UTC », alors qu'il s'agit de l'heure locale de New York. Ils sont reconvertis sans décalage, pour que les deux chemins aient exactement la même représentation des dates. Tous les événements sont gardés en Bronze ; le tri entre insertions et autres opérations se fait en Silver.

### 3.3 Silver : un seul code de nettoyage pour les deux chemins

`spark/silver/build_silver.py` construit `silver.trips` dans les deux modes (`--mode batch` et `--mode stream`), en appelant la **même fonction** `to_silver()` du module `spark/common`. Cette fonction :

1. **type** les colonnes au format du contrat (horodatages en heure locale, durée calculée en minutes) ;
2. applique **10 règles de qualité nommées** : colonne obligatoire nulle, source inconnue, montant négatif, zone hors 1–265, date hors période, départ après l'arrivée, distance négative, durée hors 1–180 min, vitesse aberrante (> 80 mph), trajet immobile (plus d'une heure à moins de 1 mph) ;
3. envoie chaque ligne rejetée en **quarantaine** (`silver/quarantine`), avec le nom de la règle en cause, au lieu de la supprimer ;
4. calcule l'**identifiant `trip_id`** : SHA-256 d'un sel secret et des champs qui identifient le trajet (vendeur, heures de départ et d'arrivée, zones), avec un séparateur pour éviter les collisions ;
5. **dédoublonne** sur `trip_id`.

La règle « montant négatif » mérite une explication. L'exploration (§5.1) a montré que 86,5 % des montants négatifs ont un jumeau exact : le même trajet, avec le même montant en positif. Ce sont des écritures d'annulation ou de contestation, pas des trajets. Les garder aurait créé des doublons : avec la règle, les `trip_id` en double passent de 54 703 à 7 012 sur octobre, puis à zéro après dédoublonnage.

**Résultats, batch 2024 :** 11 148 511 lignes en Bronze → **10 822 569 trajets** dans `silver.trips`, 318 921 lignes en quarantaine (**2,86 %**) et 7 021 doublons retirés, en 25 minutes.

**En flux**, chaque micro-lot est fusionné dans Silver par un `MERGE` « insérer si le `trip_id` est absent », limité aux dates du lot : un événement reçu deux fois ne crée pas de doublon, et le batch et le flux peuvent écrire en même temps sans conflit Delta. La quarantaine du flux passe elle aussi par un `MERGE` sur son contenu.

### 3.4 Qualité : Great Expectations à l'entrée de Silver

La suite Great Expectations (`quality/great_expectations/suite.py`) traduit chaque règle de `spark/common` en une expectation native, avec le nom de la règle et une description en français. Les seuils ne sont pas recopiés : ils sont importés du module de nettoyage, et un test vérifie que chaque règle a son expectation et que Great Expectations signale la même ligne que la quarantaine. Les deux ne peuvent donc pas diverger.

`quality/run_checks.py` applique la suite :

- sur **Bronze**, en mode informatif : il mesure ce que Silver va rejeter ;
- sur **Silver**, en mode **bloquant** : 17 expectations, dont l'unicité de `trip_id`. En batch, la suite est passée avant l'écriture ; une seule ligne invalide fait échouer le job avec un code non nul, et le DAG Airflow s'arrête là (§6.2). Le contrôle bloquant a été testé sur un échantillon construit avant l'ajout de deux règles : 368 lignes en défaut, code 1, chaîne arrêtée.

Les rapports (Data Docs) sont générés en HTML dans le lakehouse. La suite complète passe sur Silver en 4 minutes.

Un bug a été trouvé grâce à cette double vérification : Great Expectations comparait la date limite de la période en UTC, et marquait comme hors période 31 308 trajets du 31/12 après 19 h, que Spark acceptait. Le contrôle porte désormais sur la date de départ, sans fuseau.

**Taux de rejet comparés :**

| Règle | 2024 (batch) | 2025 (flux) |
|---|---|---|
| Montant négatif | 1,73 % | 1,66 % |
| Durée hors 1–180 min | 1,05 % | 0,90 % |
| Départ après l'arrivée | 0,04 % | 0,10 % |
| Trajet immobile | 0,03 % | 0,02 % |
| Vitesse aberrante | 0,01 % | 0,01 % |
| **Total** | **2,86 %** | **2,69 %** |

La qualité des données reste stable d'une période à l'autre : la dérive de 2025 (§5.6) n'est pas un problème de qualité des données, mais un changement réel du trafic.

### 3.5 Gold : réconciliation des deux chemins

`spark/gold/reconcile.py` construit `gold.trips` à partir de Silver selon une **frontière** fixe : les trajets du batch avant le 01/01/2025, ceux du flux à partir de cette date. Chaque jour n'a ainsi qu'une source de vérité, même si un fichier de 2024 contient quelques trajets de 2025 (le fichier d'octobre contient par exemple des trajets jusqu'au 14/11).

L'écriture est un **`MERGE` Delta** sur (`pickup_date`, `trip_id`). Seules les lignes nouvelles ou modifiées entrent dans le `MERGE`, et les suppressions sont traitées dans une étape séparée. Le même job construit `dim.zones` (265 zones) depuis le référentiel TLC.

**Test d'idempotence**, exigé par le cahier des charges :

1. relance sans changement : 0 ligne insérée, 0 mise à jour, 0 supprimée, aucun fichier réécrit, la version Delta reste la même ;
2. rejeu complet du flux Silver (checkpoint supprimé, 111 981 événements relus) : Silver reste à 107 718 trajets pour la partie flux, puis la réconciliation donne encore 0 · 0 · 0, avec 10 930 287 `trip_id` distincts.

Rejouer un lot ne change donc aucun KPI. Après le rejeu complet de janvier et février, `gold.trips` compte **11 852 033 trajets**.

### 3.6 Robustesse du temps réel

La chaîne temps réel a été éprouvée sur le rejeu complet de janvier et février 2025, avec deux incidents provoqués :

1. **arrêt brutal** (`docker kill`) de Bronze et Silver en plein micro-lot, relance trois minutes plus tard : chaque job a repris au lot interrompu grâce à son checkpoint ;
2. **mise en veille du PC pendant 7 h 30**, toute la chaîne gelée : reprise seule au réveil.

**Bilan :**

| Étape | Nombre | Commentaire |
|---|---|---|
| PostgreSQL | 1 057 916 trajets | source |
| Topic Kafka | 1 058 768 événements | dont 852 renvoyés en double par Debezium au réveil |
| Bronze (flux) | 1 058 768 lignes | chaque offset Kafka exactement une fois |
| Silver (flux) + quarantaine | 1 029 464 + 28 451 = 1 057 915 | `trip_id` uniques |

Debezium garantit une livraison « au moins une fois » : après une interruption, il renvoie des événements déjà publiés. Les doublons sont absorbés par Silver, dont le `MERGE` ignore un `trip_id` déjà présent. L'écart d'une ligne entre PostgreSQL et Silver correspond à deux trajets différents dont les champs identifiants sont identiques : ils ont le même `trip_id` et sont dédoublonnés, comme en batch.

Le streaming écrit beaucoup de petits fichiers (un par jour et par micro-lot). `spark/silver/compact.py` les regroupe avec `OPTIMIZE` Delta : Bronze passe de 275 fichiers à 1, Silver 2025 de 115 à 59 (un par jour), sans changer une ligne ni gêner les jobs en cours.

### 3.7 Test de bout en bout depuis un clone propre

Pour vérifier qu'un nouvel utilisateur peut tout lancer avec la seule documentation, la procédure du README a été suivie à la lettre dans un clone vierge du dépôt, avec des volumes Docker neufs et un lakehouse vide. Elle comporte six étapes : configuration du `.env`, démarrage du socle, téléchargement, chaîne batch, temps réel, puis orchestration et tableaux de bord.

Les chiffres sont identiques à ceux de l'environnement de développement : Bronze 11 148 511, Silver 10 822 569, rejeu 153 110 trajets = topic = Bronze en flux (rejeu arrêté après un quart d'heure). Le DAG `modelwatch_batch` a ensuite tourné **vert de bout en bout**, de Bronze à la publication `serving`, entraînement des deux modèles compris, et les tableaux de bord Superset et Grafana ont été créés sur ces données.

Ce test a révélé deux bugs (ordre des étapes ML et chargement du modèle depuis le serveur MLflow), corrigés par leurs responsables. Il a aussi conduit à ajouter au README les points qu'un développeur expérimenté connaît sans les écrire : mémoire à laisser libre, services à arrêter pendant les gros traitements, DAG à activer avant de le lancer, antivirus qui intercepte le HTTPS et bloque l'installation des paquets.

---

## 8. Limites et perspectives

### 8.1 Limites

**Échelle.** Toute la plateforme tourne sur un poste de développement (8 à 16 Go de mémoire), ce qui a imposé des compromis : le temps réel ne rejoue que 15 % des trajets 2025, le modèle 1 est entraîné sur 20 % des trajets de la période d'entraînement, et le worker Spark n'a que 2 cœurs et 2 Go. La chaîne batch complète, avec entraînement sur la grille réduite, prend environ 2 h 30 ; la grille d'hyperparamètres la plus large demande plusieurs heures. Ces limites tiennent au matériel et non à l'architecture, qui fonctionnerait sur un cluster sans modification du code.

**Échantillon du flux.** Avec 15 % des trajets, les fenêtres zone × heure de 2025 sont plus petites qu'en 2024, ce qui gonfle mécaniquement le PSI et baisse le score de risque du modèle 2 (§5.8). Les comparaisons entre périodes portent donc sur des taux et des moyennes, jamais sur des volumes.

**Lambda.** Le module partagé supprime la duplication du nettoyage, mais pas celle de l'exploitation : deux chemins restent à surveiller. Le contrôle qualité n'est bloquant qu'en batch.

**Données.** Les horodatages TLC sont en heure locale sans fuseau : un trajet qui traverse le passage à l'heure d'hiver (03/11/2024) a une durée faussée d'une heure. Un trajet n'est connu qu'à son arrivée : en production réelle, il faudrait aussi capter la prise en charge pour noter le trajet au moment où la prédiction est affichée.

**Observabilité.** Le retard de consommation de Kafka (*lag*) n'est pas affiché dans Grafana (§6.5) : le débit est mesuré en aval, sur les trajets notés.

**Gouvernance.** La purge de Bronze à 90 jours est spécifiée mais pas planifiée, et le masquage des petites cellules ne protège pas contre les attaques par différence (§7.3).

### 8.2 Perspectives

- **Fermer la boucle automatiquement** : aujourd'hui, le modèle 2 signale le risque et le responsable MLOps décide. Un réentraînement pourrait être déclenché par le DAG quand le risque reste au-dessus du seuil plusieurs heures, la promotion restant une décision humaine.
- **Passer à l'échelle** : exécuter les mêmes jobs sur un cluster Spark (ou un service managé) avec 100 % du flux, et entraîner le modèle 1 sur tout l'historique.
- **Fiabiliser le flux** : registre de schémas (Avro) entre Debezium et Spark, pour qu'un changement de la table source soit détecté au lieu de casser Bronze ; exporteur Prometheus pour le lag Kafka.
- **Qualité en continu** : publier les résultats de la suite Great Expectations du flux dans Grafana, à côté de l'erreur du modèle.
- **Intégration continue** : lancer automatiquement les tests du module commun et du contrat (`check_schema`) à chaque fusion dans `main`.
- **Confidentialité** : remplacer le masquage par seuil par de la confidentialité différentielle sur les agrégats publiés.

### 8.3 Conclusion

ModelWatch répond à la question posée : la chaîne détecte une dérive réelle, celle du péage de congestion de Manhattan, sur des données qu'elle reçoit en continu. Le résultat principal n'était pourtant pas celui attendu. L'erreur moyenne du modèle n'a pas augmenté ; c'est le **sens** de l'erreur qui a changé, et une surveillance fondée sur la seule MAE ne l'aurait jamais vu (§5.6). Ce constat a conduit à ajouter le biais à la règle d'alerte, puis à réentraîner une version qui supprime à la fois le biais et presque toutes les alertes.

Sur le plan de l'ingénierie, deux choix ont rendu le travail à trois possible en peu de temps : un contrat de tables écrit en code dès le premier jour, qui a permis à chaque bloc d'avancer sans attendre les autres, et un module de nettoyage unique, qui fait de Lambda une architecture à deux chemins mais à une seule logique.
