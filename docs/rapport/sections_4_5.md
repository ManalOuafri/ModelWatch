<!-- Rapport ModelWatch — sections 4 et 5 (T4.3, Hajar BENHIMA). À assembler par M (T4.2).
     Chiffres : tasks.md (Traces T0.6, T1.7, T1.8, T2.3, T2.5, T2.6, T2.7, T3.3), ml/training/exploration_2024.md, ml/cube_examples.md.
     Chiffres des §4.3–4.4, 5.3, 5.4 et 5.6 : chaîne réelle (`--source silver`, tables de M), 20/12/2026. -->

## 4. Analytics : cube Spark SQL

### 4.1 Rôle du cube

Les tables `gold.predictions` (une ligne par trajet noté) et `gold.monitoring_hourly` (une ligne par heure × zone × version) répondent à la question « que se passe-t-il maintenant ? ». Le cube répond aux questions d'analyse qui orientent les décisions du responsable MLOps (§1) : depuis quand l'erreur change, dans quels arrondissements, à quelles heures, pour quelle version. Il est construit par `spark/gold/build_cube.py`, une étape batch du DAG placée après le monitoring horaire.

### 4.2 Modèle dimensionnel

**Fait.** La table de faits est au grain *heure × zone de départ × version du modèle 1*. Elle combine deux sources Gold :

- depuis `gold.predictions`, des **sommes additives** : nombre de trajets, nombre de durées connues, somme des erreurs absolues, des erreurs au carré, des erreurs signées, des durées prédites et réelles ;
- depuis `gold.monitoring_hourly` : le PSI, l'alerte et le score de risque du modèle 2.

Stocker des sommes plutôt que des moyennes permet de recalculer exactement la MAE (Σ|e| / n), la RMSE (√(Σe² / n)) et le biais (Σe / n) à n'importe quel niveau d'agrégation : une moyenne de moyennes serait fausse dès que les volumes diffèrent.

**Dimensions et hiérarchies.**

| Dimension | Hiérarchie | Source |
|---|---|---|
| Modèle | nom du modèle → version | `model_version` |
| Zone | arrondissement → zone TLC (265 zones) | `dim.zones` (référentiel TLC) |
| Période | mois → semaine → jour ; heure de la journée ; type de jour (semaine / week-end) | `window_start` |

**Mesures.** `n_trips`, `n_with_actual`, `mae`, `rmse`, `bias` (prédit − réel : positif quand le modèle surestime la durée), durées moyennes prédite et réelle, `psi` (moyenne pondérée par les durées connues), `alert_hours`, `alert_rate` et `risk_mean`. Le biais ne fait pas partie du contrat des tables Gold ; il a été ajouté au cube parce qu'il s'est révélé être le meilleur signal de la dérive (§5.6).

### 4.3 Implémentation

Le cube est calculé en une seule requête Spark SQL `GROUP BY GROUPING SETS` sur une vue temporaire du fait, avec dix ensembles de regroupement : version ; version × mois, × semaine, × jour, × heure, × type de jour × heure ; version × arrondissement, × arrondissement × semaine ; version × zone, × zone × semaine. La fonction `grouping()` sert à nommer le niveau de chaque ligne (colonne `level`), ce qui rend les requêtes lisibles (`WHERE level = 'version×semaine'`).

Le résultat est écrit en Delta (`lakehouse/gold/cube_quality`), en mode *overwrite* : relancer l'étape donne le même cube, sans doublon. Sur les tables Gold réelles (4,6 millions de prédictions de décembre 2024 à février 2025, deux versions du modèle 1), le cube compte 4 762 lignes. Conformément au §7 (RGPD), les requêtes d'exemple excluent les cellules de moins de 10 trajets ; le masquage des tables publiées est fait dans le schéma `serving`.

### 4.4 Requêtes d'exemple

Les quatre requêtes et leurs résultats complets sont dans `ml/cube_examples.md`. Elles portent sur les tables Gold réelles : `duration_gbt-v1` appliqué aux trajets de `silver.trips` du 04/12/2024 au 28/02/2025 (batch jusqu'au 31/12, flux temps réel ensuite) et `duration_gbt-v2` sur le 10–28/02/2025 (§5.6). Le flux 2025 ne contient que 15 % des trajets (décision D-02) : on compare des MAE et des biais d'une période à l'autre, jamais des volumes.

**Q1 — Évolution hebdomadaire** (décision : examiner un changement de trafic). Voir la figure 1 et le §5.6.

![Figure 1 — MAE, biais et PSI de duration_gbt-v1 par semaine](figures/derive_hebdo.png)

*Figure 1 — Qualité de `duration_gbt-v1` par semaine (cube, niveau version × semaine). Le PSI est la moyenne des fenêtres zone × heure pondérée par les trajets.*

**Q2 — Biais par arrondissement, avant et après le 05/01/2025.**

| Arrondissement | Biais avant (min) | Biais après (min) | MAE avant | MAE après | Trajets |
|---|---|---|---|---|---|
| Manhattan | −0,89 | +2,06 | 4,29 | 3,77 | 3 808 084 |
| Queens | −2,66 | +4,64 | 8,45 | 8,17 | 344 098 |
| Brooklyn | −0,79 | +1,16 | 8,92 | 7,73 | 77 957 |
| Bronx | +3,82 | +5,74 | 14,86 | 12,47 | 15 173 |

*`duration_gbt-v1`, semaines entières avant / à partir de la semaine du 06/01/2025.*

Le basculement est général et le plus fort pour les départs du Queens (7,3 min d'écart). Sur les mêmes semaines de février, `duration_gbt-v2` ramène le biais à −0,30 min à Manhattan et −0,62 dans le Queens. Hypothèse, non vérifiée ici : une part importante de ces trajets part des aéroports vers Manhattan et traverse la zone à péage.

**Q3 — Erreur par heure de la journée.** Pour `duration_gbt-v1`, en semaine, la MAE est maximale entre 13 h et 16 h (5,7 à 6,0 min) et minimale la nuit (3,1 à 3,2 min entre 1 h et 3 h) ; le week-end, le pic se décale vers 16 h–17 h (5,4 à 5,6 min). Le modèle est moins fiable quand le trafic est le plus variable. Le biais suit le même cycle : légèrement positif le matin, négatif l'après-midi et le soir.

**Q4 — Zones à fort volume (≥ 10 000 trajets) les moins fiables** (décision : où réentraîner en priorité). En tête vient la zone 264 « Unknown » (MAE 9,69 min), dont la localisation est inconnue. Suivent l'aéroport JFK (8,61 min, 165 112 trajets), East Elmhurst (8,35) et LaGuardia (7,86), puis des zones très fréquentées de Manhattan : World Trade Center, Penn Station, Times Square (5,1 à 5,3). Les aéroports sont aussi les zones les plus souvent en alerte (92 % des heures pour JFK et LaGuardia). `duration_gbt-v2` réduit la MAE de JFK à 6,56 min. Le taux d'heures en alerte n'est pas utilisé pour ce classement : avec les minimums de volume de D-06 (§5.4), il dépend surtout du trafic de la zone, et les petites zones n'alertent presque jamais.

## 5. Machine learning : features, modèles, résultats, MLflow

### 5.1 Exploration et nettoyage des données 2024

L'exploration (`ml/training/explore_2024.py`) porte sur l'intégralité des Parquet TLC d'octobre à décembre 2024, soit 11 148 511 trajets. Elle réutilise les règles de nettoyage du module commun `spark/common`, celles qui alimentent Silver, pour que l'analyse porte exactement sur les données que verra le modèle.

- **97,18 % des lignes sont valides.** Rejets : montant négatif 1,73 %, durée hors [1, 180] min 1,05 %, départ après l'arrivée 0,04 %.
- **Montants négatifs.** 86,5 % d'entre eux ont un « jumeau » exact : même trajet, même montant en positif. Ce sont des écritures d'annulation ou de contestation (61 % en `payment_type` 4), qui créeraient des doublons. La règle de rejet est donc confirmée. Les 12 % sans jumeau ressemblent à de vrais trajets remboursés, mais ne pèsent que 0,2 % des données.
- **Durées.** La médiane est de 13,9 min et le 99e centile de 73 min : la borne de 180 min est confortable.
- **Valeurs manquantes.** `passenger_count` est absent pour 10 % des trajets, sur les mêmes lignes que `RatecodeID`. Ces trajets sont gardés, avec une catégorie « inconnu ».
- **Règles proposées pour Great Expectations.** Deux règles ont été proposées au bloc Données : vitesse supérieure à 80 mph (929 lignes) et trajet immobile de plus d'une heure (3 852 lignes).

### 5.2 Features du modèle 1

Le modèle prédit la durée **au départ du trajet**. Seules des informations connues à ce moment sont utilisées (décision D-05) :

- **calendrier** : heure, jour de la semaine, week-end, jour férié ;
- **trajet** : nombre de passagers (« inconnu » si absent ou hors 1–6), vendeur ;
- **agrégats appris sur la période d'entraînement** : durée médiane par paire de zones, par paire × tranche de 3 h, par zone de départ et d'arrivée ; distance médiane de la paire ; nombre de trajets de la paire (fiabilité). Sous 30 trajets, chaque agrégat se replie sur un niveau plus large (paire → zone de départ → global).

**La distance réelle (`trip_distance`) est exclue** : elle n'est connue qu'à l'arrivée et ferait « fuiter » la réponse. Elle est remplacée par la distance médiane de la paire de zones. Les montants et le type de paiement sont exclus pour la même raison.

L'exploration a mesuré le pouvoir prédictif de ces groupes (MAE sur décembre d'une médiane apprise sur octobre–novembre) : 10,01 min pour une constante, 9,93 avec l'heure seule, 5,66 avec la paire de zones, 5,19 avec la paire × l'heure. La paire de zones porte l'essentiel du signal, et l'heure n'apporte que combinée à elle.

Les agrégats sont calculés sur le train seulement, puis sauvegardés avec le modèle dans MLflow (artefact `feature_stats/`) et réappliqués tels quels à la validation, au test et au scoring : aucune information future n'entre dans le modèle, et le scoring calcule exactement les mêmes features que l'entraînement (module commun `ml/training/features.py`).

### 5.3 Modèle 1 : régression de la durée

**Protocole.**

- **Découpage temporel par jours entiers** : 70 % pour le train (01/10 → 03/12/2024), 15 % pour la validation (→ 17/12), 15 % pour le test (→ 31/12). Le modèle n'est jamais évalué sur une période antérieure à son entraînement.
- **Baseline** : durée médiane par paire de zones, avec le même repli.
- **Modèle** : `GBTRegressor` de Spark MLlib, grille de deux profondeurs (6 et 8) choisie sur la MAE de validation. Le GBT est entraîné sur 20 % des 7,5 millions de trajets du train, par contrainte de mémoire en local. Les agrégats de features, eux, utilisent tout le train.

**Résultats sur le test** (1 338 919 trajets, deuxième quinzaine de décembre 2024) :

| | MAE (min) | RMSE (min) | Erreur médiane (min) |
|---|---|---|---|
| Baseline (médiane par paire) | 5,39 | 8,92 | 3,30 |
| **GBT `duration_gbt-v1`** (profondeur 8) | **4,60** | **7,26** | **3,06** |

Le GBT réduit la MAE de **14,7 %** et la RMSE de 18,6 %. La plus forte baisse de la RMSE indique qu'il corrige surtout les grosses erreurs. Les features les plus importantes sont la médiane paire × tranche horaire (0,59), l'heure (0,10) et le nombre de trajets de la paire (0,06). Entraîné sur une seule semaine (l'échantillon Silver du 07 au 13/10/2024), le même protocole donne 5,37 min contre 6,05 pour la baseline (−11,3 %). Appliqué à la vraie table `silver.trips` produite par le bloc Données, sur la même période de test (18–31/12/2024), `duration_gbt-v1` obtient une MAE de 4,62 min et une RMSE de 7,28 min : les résultats sont identiques, à 0,02 min près, ce qui confirme que la chaîne d'ingestion et le nettoyage hors ligne de l'exploration produisent les mêmes données.

### 5.4 Scoring et monitoring

Le scoring batch (`ml/scoring/score_batch.py`) charge la version demandée depuis le registre MLflow, recalcule les features avec les agrégats sauvegardés et écrit `gold.predictions`. Les prédictions sont bornées à [1, 180] min. L'écriture se fait par `MERGE` Delta sur (`trip_id`, `model_version`) : rejouer un lot ne double rien.

Le monitoring (`ml/monitoring/compute_monitoring.py`) agrège par heure × zone × version, plus une ligne « toutes zones » (zone 0) : volume, couverture, MAE, RMSE, PSI et alerte.

- **PSI.** Les durées réelles de chaque fenêtre sont comparées à la distribution de la période d'entraînement du modèle, en 10 classes (déciles : 5,3 / 7,4 / … / 34,2 min). La référence est prise par zone × tranche de 3 h, car le trafic de 3 h et celui de 17 h ne sont pas comparables. Elle se replie sur toutes zones sous 100 trajets, et le PSI vaut null sous 30 durées connues. Repères usuels : < 0,1 stable, 0,1–0,25 à surveiller, > 0,25 dérive forte.
- **Alerte (décision D-06).** Une cellule heure × zone est en alerte si (au moins 30 durées connues dans l'heure **et** MAE > 5,98 min, soit la MAE de test × 1,3) **ou** (au moins 200 durées connues sur les 24 dernières heures de la zone **et** |biais moyen| > 2 min, biais = prédit − réel). Une heure sans durée connue n'est jamais en alerte. Les deux minimums de volume répondent à un problème constaté avec la première règle, « MAE > seuil » sans condition : une heure à un ou deux trajets lents suffisait à la déclencher, et 36 % des cellules de l'échantillon étaient en alerte (2,8 % avec D-06). Le biais glissant répond à la dérive décrite au §5.6, que la MAE ne voit pas. Le PSI reste une mesure d'information et n'entre pas dans l'alerte : sur 30 à 100 trajets, il atteint déjà 0,16 en médiane sans aucune dérive, par simple effet d'échantillon.

Sur la chaîne réelle (`silver.trips` du bloc Données, décembre noté en batch, janvier–février noté en continu par le scoring temps réel), `gold.predictions` compte 4 611 279 lignes et `gold.monitoring_hourly` 230 276 lignes, toutes conformes au contrat et sans doublon. Pour la ligne « toutes zones » de `duration_gbt-v1`, la part des heures en alerte est de 27,5 % avant les fêtes, 31,7 % pendant, 96,4 % du 05 au 19/01 et 70,9 % ensuite.

### 5.5 Modèle 2 : risque de dégradation

**Problème.** Pour chaque fenêtre d'une heure et chaque zone, le modèle 2 prédit si la MAE de l'**heure suivante** dépassera le seuil, afin de planifier un réentraînement avant que l'erreur ne soit visible.

**Features** (connues à la fin de l'heure) :

- état de l'heure : MAE, RMSE, PSI, volume, couverture, valeurs manquantes, alerte en cours ;
- historique de la zone : MAE une et deux heures avant, moyennes sur 3 h et 24 h, PSI moyen sur 3 h, volume relatif aux 24 h précédentes ;
- calendrier de l'heure suivante.

**Cible.** La cible reste « MAE > seuil » et ne reprend pas la colonne `alert` : le modèle 2 anticipe une hausse de l'erreur, alors que le biais glissant de l'alerte évolue lentement et se prévoit trivialement. La cible n'est définie que si l'heure suivante compte au moins 10 durées connues : en dessous, une MAE mesure du bruit, pas une dégradation.

**Déséquilibre (D-03).** Le risque initial était le manque de positifs avant 2025. Deux mesures y répondent :

1. le modèle est entraîné sur un historique qui inclut une partie de 2025 (train 04/12/2024 → 02/02/2025, validation → 15/02, test → 28/02), avec un test strictement postérieur ;
2. les classes sont pondérées pour peser autant l'une que l'autre.

Les positifs se sont révélés moins rares que prévu : 12 à 14 % des fenêtres.

**Modèle.** Régression logistique MLlib, régularisation choisie sur la PR-AUC de validation, seuil de décision choisi sur le F1 de validation (0,7).

**Résultats sur le test** (16 146 fenêtres, 12 % positives) :

| | Rappel | Précision | F1 | PR-AUC |
|---|---|---|---|---|
| Règle de seuil (« MAE > seuil maintenant ⇒ MAE > seuil l'heure suivante ») | 0,633 | 0,615 | 0,624 | 0,640 |
| **Modèle 2 `degradation_lr-v2`** | **0,718** | **0,628** | **0,670** | **0,723** |

À précision égale, le modèle 2 détecte 14 % de dégradations en plus que la règle. Les variables les plus influentes sont l'heure suivante (le risque suit le cycle du trafic), la MAE courante, la MAE moyenne des 3 dernières heures et le PSI récent.

Une première version, `degradation_lr-v1`, avait été entraînée avec l'ancienne définition de l'alerte (« MAE > seuil »), qui fait partie de ses features. Après la décision D-06, cette feature a changé de sens : appliquée aux nouvelles données, v1 garde la même PR-AUC (0,726) mais perd en précision (0,592, F1 0,664). Le modèle a donc été réentraîné sur la nouvelle définition. `degradation_lr-v2` est la version en production et v1 est retirée, ce qui illustre à petite échelle le cycle surveiller → réentraîner → promouvoir que le projet outille. Le modèle remplit la colonne `risk_score` de `gold.monitoring_hourly`. Comme les classes sont pondérées, ce score se lit par rapport au seuil de décision de 0,7, et non comme une probabilité calibrée.

### 5.6 Résultat principal : une dérive sans hausse de la MAE

Le scénario attendu était « péage de congestion le 05/01/2025 → hausse de l'erreur → alerte ». Les données réelles montrent autre chose (figure 1) :

- **La MAE baisse** : 4,75 min en décembre, 4,40 en janvier, 4,20 en février.
- **Le biais change de signe.** Le modèle sous-estimait les durées en décembre (biais de −2,07 min la semaine du 09/12, trafic des fêtes ; −1,08 sur le mois). Il les surestime de +2,71 min la semaine du 06/01, et de +2,47 puis +2,07 min sur janvier et février.
- **Les trajets sont plus courts.** La durée médiane passe de 14,6 à 11,5 min, ce qui est cohérent avec la baisse de trafic attendue du péage.
- **Le PSI monte** : de 0,15–0,19 en décembre à 0,28 la semaine du 30/12, puis 0,44–0,55 en 2025. Une partie de cette hausse en 2025 vient de l'échantillon : le flux ne contient que 15 % des trajets, les fenêtres zone × heure sont plus petites et le PSI y est mécaniquement plus élevé (jusqu'à 2,46 sur des heures de nuit à 30–50 trajets). Sur l'historique de développement, avec 100 % des trajets, le PSI plafonnait à 0,29–0,30.

L'effet des fêtes et celui du péage se superposent : le PSI commence à monter dès la semaine du 30/12, qui contient le 1er janvier. Le basculement du biais, lui, se prolonge sur tout janvier et février. Ces constats sont les mêmes sur la chaîne réelle et sur l'historique de développement construit avant elle.

**Conséquence pour le monitoring.** Une alerte fondée sur la seule MAE ne détecte pas ce changement : les erreurs ont changé de sens, pas de taille. Le modèle est pourtant devenu systématiquement biaisé, ce qui justifie un réentraînement. La dérive est visible dans le PSI et le biais. L'équipe a donc étendu la règle d'alerte au biais moyen sur 24 h glissantes (décision D-06, §5.4) plutôt qu'au PSI, trop bruité par cellule, et sans ajouter de colonne au contrat : la ligne « toutes zones » passe en alerte 96,4 % des heures du 05 au 19/01, contre 27,5 % avant les fêtes.

**Réentraînement.** Pour fermer la boucle surveiller → réentraîner → promouvoir, une deuxième version du modèle 1, `duration_gbt-v2`, a été entraînée sur le nouveau régime seulement (train du 06 au 31/01/2025, validation jusqu'au 09/02, test du 10 au 28/02), avec le même protocole et la même profondeur que v1. Sur son test, elle obtient une MAE de 3,43 min et une RMSE de 5,57 min, contre 4,25 et 7,54 pour la baseline (−19,2 %). Comparées sur les mêmes 354 447 trajets réels du 10 au 28/02 :

| `gold.predictions`, 10–28/02/2025 | MAE (min) | Biais (min) | Heures « toutes zones » en alerte |
|---|---|---|---|
| `duration_gbt-v1` (production) | 4,23 | +2,17 | 79,6 % |
| **`duration_gbt-v2` (candidate)** | **3,42** | **−0,30** | **3,0 %** |

v2 supprime le biais et presque toutes les alertes. Elle est enregistrée comme `candidate` et n'est pas encore promue : la promotion, qui consiste à déplacer l'alias `production`, est l'étape jouée pendant la démonstration. Le scoring temps réel relit cet alias à chaque micro-lot et bascule alors sur v2 sans redémarrage.

### 5.7 Suivi MLflow et gestion des versions

Chaque entraînement est un run MLflow, avec deux expériences : `duration_regression` et `degradation_classifier`. Un run contient :

- les paramètres : période, grille, features ;
- les métriques : validation, test, baseline ou règle ;
- les artefacts : agrégats de features, référence du PSI, importances ou coefficients.

Un modèle n'est enregistré dans le registre (`duration_gbt`, `degradation_lr`) que s'il bat sa référence sur le test. Les versions suivent la convention `<nom>-v<n>`, qui est aussi la valeur écrite dans les tables Gold. L'alias `production` du registre désigne la version active. La table `gold.model_versions` est reconstruite depuis le registre à chaque entraînement et chaque monitoring : version, type, date, période d'entraînement, métriques de test et statut (`production`, `candidate`, `retired`). Promouvoir une version, l'une des décisions du §1, revient à déplacer cet alias. Les modèles ont d'abord été suivis dans un dossier local (`mlruns/`), puis le registre a été recopié sur le serveur MLflow de la plateforme (registre dans PostgreSQL, artefacts sur volume) avec les mêmes numéros de version et les mêmes alias (`ml/migrate_registry.py`, idempotent) : le DAG et le scoring temps réel le lisent via `MLFLOW_TRACKING_URI`, et les résultats de scoring sont identiques avant et après la copie.

### 5.8 Limites

- **Modèle 1 entraîné sur un sous-échantillon.** Le GBT n'a vu que 20 % des trajets du train, par contrainte de mémoire en local. Un entraînement complet sur un cluster plus large améliorerait probablement les résultats.
- **Changement d'heure.** Les horodatages TLC sont en heure locale : les trajets qui traversent le passage à l'heure d'hiver (03/11/2024, 1 h–2 h) ont une durée faussée d'une heure.
- **Historique du modèle 2.** Il a été entraîné sur un historique construit hors ligne à partir des Parquet 2025 complets, avant que le flux temps réel existe. Il couvre moins de trois mois et une seule dérive majeure. Le flux réel ne contient que 15 % des trajets : les fenêtres de 2025 sont plus petites qu'à l'entraînement, et le score moyen de risque y est plus bas (0,45 contre 0,59 en décembre). Un réentraînement sur `gold.monitoring_hourly` réelle est la prochaine étape.
- **PSI sur un flux échantillonné.** Avec 15 % des trajets, le PSI de 2025 est gonflé par l'effet d'échantillon dans les petites fenêtres ; il est à lire sur la ligne « toutes zones » ou sur plusieurs semaines, pas heure par heure.
- **`risk_score` non calibré.** Les classes sont pondérées : le score se compare au seuil de 0,7 et ne doit pas être lu comme une probabilité.
- **Alertes dans les petites cellules.** Les minimums de volume de D-06 écartent le bruit, mais une zone à faible trafic n'atteint presque jamais 200 durées connues en 24 h : sa dérive n'est vue qu'à travers la ligne « toutes zones ».
- **Délai de l'alerte de biais.** Le biais est moyenné sur 24 h : une dérive brutale met plusieurs heures à franchir le seuil, et la durée réelle n'est connue qu'à l'arrivée du trajet.
