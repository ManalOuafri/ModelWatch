# T0.6 : exploration des Parquet 2024 et choix des features (D-05)

Script : `ml/training/explore_2024.py`. Il réutilise les règles de `spark/common/cleaning.py`, celles de Silver.

Lancement (venv, environ 6 min sur 8 cœurs) :

```bash
export SPARK_HOME="$(.venv/bin/python -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))')"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_SUBMIT_ARGS="--master local[8] --driver-memory 6g --conf spark.ui.enabled=false pyspark-shell"
.venv/bin/python -m ml.training.explore_2024
```

Données : `yellow_tripdata_2024-10/11/12`, soit **11 148 511 lignes brutes**, sur toute la période et sans échantillonnage.

## 1. Rejets des règles actuelles de `spark/common`

| Règle (première violée) | Lignes | % |
|---|---|---|
| valides | 10 834 371 | 97,18 |
| `montant_negatif` | 192 485 | 1,73 |
| `duree_hors_1_180` | 117 566 | 1,05 |
| `depart_apres_arrivee` | 4 065 | 0,04 |
| `date_hors_periode` | 24 | 0,00 |

Les 24 lignes hors période ont des dates aberrantes (2002, 2008, 2009) ou débordent sur sept. 2024 et janv.–mars 2025.

## 2. La règle `montant_negatif` est confirmée

Sur les 192 485 lignes à montant négatif :

| Cas | Lignes | % |
|---|---|---|
| jumeau exact : même clé (vendeur, départ, arrivée, zones) et montant à +x $ | 166 578 | 86,54 |
| même clé, montant différent | 2 343 | 1,22 |
| aucune ligne positive de même clé | 23 564 | 12,24 |

- Type de paiement : 4 (contestation) pour 61 % des lignes, 2 (espèces) pour 24 %, 3 (gratuit) pour 14 %.
- Les **lignes sans jumeau** ont l'air de vrais trajets remboursés : durée médiane 10,2 min, distance médiane 1,29 mi, montant médian −16,8 $, distance nulle pour seulement 6 % d'entre elles.
- **Décision :** on garde la règle telle quelle. Sinon, on garderait des doublons (88 % des cas). Le coût est faible : 23 564 vrais trajets perdus, soit 0,2 % des données. Leurs durées sont proches de la distribution générale, ce qui limite le biais.

## 3. Lignes valides (10 834 371)

**Durée (min).** Quantiles 0,1 / 1 / 5 / 25 / 50 / 75 / 95 / 99 / 99,9 % :
1,2 / 2,3 / 4,0 / 8,4 / **13,9** / 22,5 / 45,9 / 73,0 / 106,8. La moyenne est de 17,8 min, avec un écart-type de 14,3.

La distribution est asymétrique à droite : 70 % des trajets durent moins de 20 min, et 0,05 % plus de 120 min. La borne de 180 min est confortable.

**Cas suspects**, en pourcentage des lignes valides :

| Cas | Lignes | % | Proposition |
|---|---|---|---|
| distance = 0 | 130 985 | 1,21 | garder dans Silver ; exclure de l'entraînement |
| vitesse > 80 mph | 929 | 0,01 | **nouvelle règle Silver** `vitesse_aberrante` |
| vitesse < 1 mph et durée > 60 min (compteur oublié) | 3 852 | 0,04 | **nouvelle règle Silver** `trajet_immobile` |
| distance > 100 mi | 357 | 0,00 | couvert par `vitesse_aberrante` en grande partie |
| `passenger_count` null | 1 087 883 | 10,04 | garder ; null = catégorie « inconnu » (même 1,09 M de lignes que `RatecodeID` et `store_and_fwd_flag` nulls : un enregistrement incomplet du vendeur) |
| `passenger_count` = 0 | 91 657 | 0,85 | garder ; traité comme « inconnu » |
| `passenger_count` > 6 | 23 | 0,00 | garder ; traité comme « inconnu » |
| départ en zone 264/265 (inconnue) | 29 665 | 0,27 | garder ; la zone reste une catégorie à part |
| arrivée en zone 264/265 | 85 372 | 0,79 | idem |
| même zone de départ et d'arrivée | 449 889 | 4,15 | garder (courts trajets réels) |
| `vendor_id` null | 0 | 0 | — |

Vendeurs : 2 (77 %), 1 (23 %) et 6 (373 lignes).

**Effet de l'heure de départ :** la durée médiane va de 10,4 min (3 h) à 15,7 min (14 h–16 h).
**Effet du jour :** il est faible, de 13,2 min (dimanche) à 14,4 min (mercredi).
**Jours fériés :** le volume chute le 25/12 (52 k trajets, contre 118 k en moyenne sur la période), les 24–31/12 et à Thanksgiving (28–29/11).

## 4. Pouvoir prédictif des features connues au départ

On mesure, sur décembre, la MAE d'une médiane par groupe apprise sur oct.–nov. :

| Groupe | MAE (min) | RMSE (min) |
|---|---|---|
| constante (médiane globale) | 10,01 | 15,70 |
| heure | 9,93 | 15,52 |
| zone de départ | 8,74 | 13,23 |
| **paire de zones (baseline T1.7)** | **5,66** | **9,15** |
| paire de zones × week-end | 5,63 | 9,11 |
| paire de zones × heure | 5,19 | 8,85 |

- **La paire de zones porte l'essentiel du signal.** L'heure n'apporte presque rien seule, mais beaucoup combinée à la paire. Le GBT doit donc pouvoir croiser ces deux informations.
- **Couverture des paires :** oct.–nov. comptent 38 347 paires vues, dont 30 952 ont moins de 30 trajets. Elles représentent pourtant peu de volume : 97,6 % des trajets de décembre ont une paire avec au moins 30 trajets d'entraînement. Il faut un repli (zone de départ, puis médiane globale) pour les paires rares ou inconnues.
- **L'objectif du modèle 1** est de passer nettement sous 5,66 min de MAE, la baseline. L'aperçu paire × heure (5,19) montre qu'environ 8 % de gain est à portée.

## 5. Features retenues (modèle 1)

Toutes sont connues **au moment du départ**. Les agrégats sont calculés **sur la période d'entraînement seulement**, puis appliqués tels quels à la validation, au test et au scoring : il n'y a donc pas de fuite d'information future.

| Feature | Calcul | Type |
|---|---|---|
| `pu_zone_id`, `do_zone_id` | zones TLC | catégorielle (via les agrégats ci-dessous ; 265 valeurs, trop pour un index MLlib direct) |
| `hour` | `hour(pickup_ts)` | numérique 0–23 |
| `dow` | `dayofweek(pickup_ts)` | numérique 1–7 |
| `is_weekend` | samedi ou dimanche | 0/1 |
| `is_holiday` | jours fériés fédéraux NY + 24/12 et 31/12 (liste fixe dans le code) | 0/1 |
| `passenger_count_f` | `passenger_count` si 1–6, sinon −1 (inconnu) | numérique |
| `vendor_id` | identifiant vendeur | numérique |
| `pair_median_min` | médiane de la durée par paire (repli : zone de départ, puis global si < 30 trajets) | numérique |
| `pair_hour_median_min` | médiane par paire × tranche horaire de 3 h (même repli) | numérique |
| `pair_median_dist_mi` | distance médiane par paire : **elle remplace `trip_distance`** | numérique |
| `pair_log_count` | log(1 + nombre de trajets de la paire) : la fiabilité des agrégats | numérique |
| `pu_median_min`, `do_median_min` | médiane par zone de départ / d'arrivée | numérique |

**Exclues (fuite ou inconnues au départ) :** `trip_distance` (mesurée à l'arrivée), `dropoff_ts`, tous les montants (`fare`, `tip`, `tolls`, `total`…), `payment_type`. Sont aussi exclues `RatecodeID`, `store_and_fwd_flag` et `airport_fee` : elles sont absentes de `silver.trips` (contrat) et souvent nulles.

**Filtre d'entraînement (dans `ml/`, pas dans Silver) :** on exclut `trip_distance_mi = 0`, soit 1,2 % des trajets (annulations ou compteur sans déplacement). Le scoring et le monitoring, eux, notent **tous** les trajets de Silver, pour que la MAE mesurée reflète la réalité.

## 6. Règles de nettoyage proposées pour Silver (à reprendre par M dans GE, T1.5)

1. `montant_negatif` : **confirmée**, telle qu'elle est (§2).
2. **Nouvelle** `vitesse_aberrante` : rejet si `trip_distance_mi / (duration_min / 60) > 80`, soit 929 lignes (0,01 %).
3. **Nouvelle** `trajet_immobile` : rejet si `duration_min > 60` et vitesse < 1 mph, soit 3 852 lignes (0,04 %). C'est un compteur resté allumé : la durée ne correspond pas à un trajet.
4. Existantes, confirmées : durée 1–180 min, départ avant l'arrivée, zones 1–265, date dans la période, distance ≥ 0.
5. Pas de règle sur `passenger_count`, les zones 264/265 ou la distance nulle : ces cas sont traités côté modèle, pour ne pas perdre de trajets réels.

Limite connue : les trajets qui traversent le passage à l'heure d'hiver (03/11/2024, 1 h–2 h) ont une durée faussée d'une heure. Ils sont rares, car une seule heure dans l'année est concernée. Ceux dont l'arrivée affichée précède le départ sont rejetés par `depart_apres_arrivee` ; les autres gardent une durée faussée, mais leur poids est négligeable.
