# ModelWatch — protection des données (RGPD)

Bloc S, T3.2. Complète le catalogue (`governance/catalog.yml`, `catalog.html`), qui donne pour chaque
table son propriétaire, sa source, ses règles qualité, sa rétention, son niveau de données personnelles
et son lignage.

## 1. Traitement

| | |
|---|---|
| Responsable (fictif) | compagnie de taxis, équipe MLOps |
| Finalité | surveiller en continu la qualité d'un modèle qui prédit la durée des trajets (erreur, dérive des données) et alerter le responsable MLOps avant que l'erreur dépasse un seuil métier |
| Finalités exclues | suivi d'un chauffeur, d'un passager ou d'un véhicule ; profilage ; tarification individuelle |
| Base légale (scénario réel) | intérêt légitime de la compagnie (fiabilité d'un service), art. 6.1.f |
| Données (projet) | NYC TLC Yellow Taxi, oct. 2024 – fév. 2025, données publiques déjà dépersonnalisées par la TLC (pas de nom, pas de plaque, pas de coordonnées GPS) |
| Personnes concernées (scénario réel) | passagers et chauffeurs |

Même si les données du projet sont publiques, la chaîne est conçue comme si elle traitait les trajets
réels de la compagnie : c'est ce cas que les mesures ci-dessous protègent.

## 2. Minimisation

- **Localisation** : uniquement les 265 zones TLC (taille d'un quartier), jamais de coordonnées.
- **Colonnes** : Silver ne garde que ce qui sert au modèle et au monitoring (horodatages, zones,
  passagers, distance, durée). Montants, pourboires, type de paiement et RatecodeID restent en Bronze
  (90 jours) et ne vont pas plus loin.
- **Features** : seulement des informations connues au départ du trajet (D-05).
- **Publication** : aucune ligne par trajet ne quitte le lakehouse. PostgreSQL (`serving`) reçoit des
  agrégats : heure × zone × version, et minute × version toutes zones confondues.

## 3. Pseudonymisation

- `trip_id = sha256(sel | vendor_id | pickup_ts | dropoff_ts | pu_zone_id | do_zone_id)` (§2.1).
- Le sel (`TRIP_ID_SALT`, 64 caractères hexadécimaux aléatoires) est dans `.env`, jamais dans Git.
  Sans le sel, on ne peut pas recalculer un `trip_id` à partir d'un trajet connu.
- Il s'agit de **pseudonymisation**, pas d'anonymisation : avec le sel et la donnée source, on retrouve
  le lien. Silver, Gold et `gold.predictions` restent donc des données personnelles (catalogue :
  `pseudonymisees`).

## 4. Risque de ré-identification : le cas NYC 2014

En 2014, la TLC a publié 173 millions de trajets avec les numéros de licence et de médaillon hachés en
MD5 **sans sel**. Comme ces numéros ont un format court et connu, il a suffi de hacher toutes les
valeurs possibles pour inverser le hachage en quelques heures. En croisant ensuite les horodatages et
les coordonnées GPS avec des photos de paparazzis, des journalistes ont retrouvé les trajets de
célébrités (lieu de départ, d'arrivée, pourboire).

Ce que ModelWatch en retient :

| Faiblesse de 2014 | Mesure ModelWatch |
|---|---|
| hachage sans sel, espace de valeurs petit | SHA-256 **salé**, sel secret de 256 bits hors Git |
| coordonnées GPS exactes | zones TLC seulement |
| données à la ligne publiées | publication d'agrégats seulement |
| petits groupes identifiables | cellules de moins de **10 trajets masquées** dans les vues |

Risque résiduel : une personne qui connaît l'heure exacte et les zones d'un trajet peut le retrouver
dans Silver. C'est pourquoi Bronze, Silver et Gold ne sont lisibles que par les jobs (aucun accès
direct depuis les dashboards).

## 5. Masquage des petits effectifs (k = 10)

Les dashboards ne lisent que les vues `serving.v_*` (rôle `mw_lecture`) :

- `v_monitoring_zone`, `v_alerts` : les cases heure × zone de moins de 10 trajets sont retirées ;
- `v_predictions_minute` : les minutes de moins de 10 trajets sont retirées ;
- les KPI toutes zones (zone 0) sont calculés à partir des cases visibles.

À chaque publication, `scripts/publish_serving.py` se connecte en `mw_lecture` et vérifie (sinon
code 1) qu'aucune ligne de moins de 10 trajets n'est visible et que la table brute
`serving.monitoring_hourly` est refusée.

## 6. Sécurité et contrôle d'accès (T2.10)

| Rôle | Où | Droits |
|---|---|---|
| `mw_ingestion` | PostgreSQL `modelwatch` | écrire dans `serving` (publication) |
| `mw_analyste` | PostgreSQL `modelwatch` | lire tout `serving` (tables + vues) |
| `mw_lecture` | PostgreSQL `modelwatch` | lire les vues masquées `serving.v_*` seulement |
| Admin / Alpha / Gamma | Superset | Gamma (lecture des dashboards) pour les utilisateurs métier ; base Superset connectée en `mw_lecture` |
| Admin / Viewer | Grafana | Viewer pour le responsable MLOps ; source de données en `mw_lecture` ; inscription et accès anonyme désactivés |

- `PUBLIC` n'a plus de droit sur la base `modelwatch`, le schéma `public`, ni de connexion aux bases
  `airflow`, `mlflow` et `superset`.
- Secrets (mots de passe, clés Airflow/Superset, sel) uniquement dans `.env`, ignoré par Git ;
  `.env.example` liste les variables sans valeur.
- Les URL de connexion des services sont construites au démarrage (`docker/ops/db_url.py`), sans
  mot de passe dans les fichiers compose.

## 7. Conservation

| Données | Durée |
|---|---|
| Bronze (`bronze.trips`), quarantaine | 90 jours (source TLC rejouable) |
| Silver, Gold | durée du projet (entraînement, référence de dérive) |
| `serving.*` | remplacées à chaque publication |
| `gold.model_versions`, registre MLflow | permanente (traçabilité des décisions) |

Mise en œuvre de la purge Bronze (prévue, hors démo) : `DELETE FROM delta.\`lakehouse/bronze/trips\`
WHERE _ingestion_ts < current_timestamp() - INTERVAL 90 DAYS` puis `VACUUM`, en tâche Airflow
hebdomadaire.

## 8. Droits des personnes (scénario réel)

- **Information** : mention dans les conditions du service de taxi (finalité de surveillance du modèle).
- **Accès / effacement** : la compagnie retrouve les trajets d'une personne à partir de ses propres
  enregistrements (heure, zones), recalcule le `trip_id` avec le sel, puis supprime les lignes
  (`DELETE` Delta sur Bronze, Silver, Gold, `gold.predictions`, puis `VACUUM`). Les agrégats publiés
  ne permettent pas d'isoler une personne et ne sont pas concernés.
- **Opposition** : possible ; elle n'affecte que l'historique d'entraînement.
- **Décision automatisée** : aucune décision n'est prise sur une personne ; les décisions portent sur
  le modèle (promouvoir, examiner, réentraîner, suspendre) et restent humaines.
