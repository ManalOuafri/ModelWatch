# Cube Spark SQL — requêtes d'exemple (T2.7)

Généré par `spark/gold/build_cube.py --source silver` à partir de `/opt/modelwatch/lakehouse/gold/cube_quality`.
Trajets 2025 = le flux rejoué, soit 15 % des trajets (D-02) : comparer les MAE et les biais d'une période à l'autre, pas les volumes.
Cellules de moins de 10 trajets exclues (§0 RGPD). `bias` = prédit − réel (positif : le modèle surestime la durée).

## Q1 · Évolution hebdomadaire : erreur, biais et dérive (décision : examiner un changement de trafic)

Le biais change de signe et le PSI monte quand le trafic change, même si la MAE reste stable.

```sql
SELECT week, model_version, n_trips, ROUND(mae, 2) AS mae, ROUND(rmse, 2) AS rmse, ROUND(bias, 2) AS bias, ROUND(avg_actual_min, 2) AS duree_moy, ROUND(psi, 3) AS psi, alert_hours, ROUND(risk_mean, 3) AS risk_mean FROM cube_quality WHERE level = 'version×semaine' AND n_trips >= 10 ORDER BY model_version, week
```

| week | model_version | n_trips | mae | rmse | bias | duree_moy | psi | alert_hours | risk_mean |
|---|---|---|---|---|---|---|---|---|---|
| 2024-12-02 | duration_gbt-v1 | 674900 | 4.76 | 7.57 | -1.53 | 18.83 | 0.175 | 1697 | 0.585 |
| 2024-12-09 | duration_gbt-v1 | 974482 | 5.0 | 8.14 | -2.07 | 19.2 | 0.19 | 3655 | 0.614 |
| 2024-12-16 | duration_gbt-v1 | 880293 | 4.45 | 7.07 | -0.87 | 17.72 | 0.151 | 1196 | 0.59 |
| 2024-12-23 | duration_gbt-v1 | 534810 | 4.85 | 7.52 | 0.53 | 16.99 | 0.234 | 1767 | 0.593 |
| 2024-12-30 | duration_gbt-v1 | 226422 | 4.67 | 7.31 | 0.81 | 15.95 | 0.283 | 1977 | 0.514 |
| 2025-01-06 | duration_gbt-v1 | 109502 | 4.44 | 6.52 | 2.71 | 14.39 | 0.548 | 3022 | 0.451 |
| 2025-01-13 | duration_gbt-v1 | 123615 | 4.35 | 6.35 | 2.55 | 14.59 | 0.533 | 3531 | 0.451 |
| 2025-01-20 | duration_gbt-v1 | 122893 | 4.3 | 6.34 | 2.41 | 14.61 | 0.461 | 3096 | 0.443 |
| 2025-01-27 | duration_gbt-v1 | 126762 | 4.15 | 6.15 | 2.12 | 14.88 | 0.439 | 2464 | 0.453 |
| 2025-02-03 | duration_gbt-v1 | 128706 | 4.21 | 6.31 | 1.87 | 15.04 | 0.465 | 2039 | 0.454 |
| 2025-02-10 | duration_gbt-v1 | 135630 | 4.11 | 6.07 | 1.86 | 15.3 | 0.44 | 2352 | 0.457 |
| 2025-02-17 | duration_gbt-v1 | 125972 | 4.29 | 6.35 | 2.49 | 14.83 | 0.475 | 3209 | 0.462 |
| 2025-02-24 | duration_gbt-v1 | 92845 | 4.31 | 6.43 | 2.19 | 15.92 | 0.445 | 1836 | 0.492 |
| 2025-02-10 | duration_gbt-v2 | 135630 | 3.44 | 5.49 | -0.55 | 15.3 | 0.353 | 227 | 0.395 |
| 2025-02-17 | duration_gbt-v2 | 125972 | 3.33 | 5.32 | -0.05 | 14.83 | 0.352 | 129 | 0.365 |
| 2025-02-24 | duration_gbt-v2 | 92845 | 3.53 | 5.75 | -0.3 | 15.92 | 0.362 | 155 | 0.42 |

## Q2 · Biais par arrondissement, avant / après le 05/01/2025 (où le modèle s'est-il trompé de sens ?)

Semaines entières avant la semaine du 06/01/2025 contre semaines à partir du 06/01/2025, par version (une version entraînée après le 05/01 n'a pas de « avant »). Les versions ne couvrent pas forcément la même période : comparer v1 et v2 semaine par semaine avec Q1.

```sql
SELECT model_version, borough, ROUND(SUM(CASE WHEN week < '2025-01-06' THEN bias * n_with_actual END) / SUM(CASE WHEN week < '2025-01-06' THEN n_with_actual END), 2) AS biais_avant, ROUND(SUM(CASE WHEN week >= '2025-01-06' THEN bias * n_with_actual END) / SUM(CASE WHEN week >= '2025-01-06' THEN n_with_actual END), 2) AS biais_apres, ROUND(SUM(CASE WHEN week < '2025-01-06' THEN mae * n_with_actual END) / SUM(CASE WHEN week < '2025-01-06' THEN n_with_actual END), 2) AS mae_avant, ROUND(SUM(CASE WHEN week >= '2025-01-06' THEN mae * n_with_actual END) / SUM(CASE WHEN week >= '2025-01-06' THEN n_with_actual END), 2) AS mae_apres, SUM(n_trips) AS n_trips FROM cube_quality WHERE level = 'version×arrondissement×semaine' GROUP BY model_version, borough HAVING SUM(n_trips) >= 10 ORDER BY model_version, n_trips DESC
```

| model_version | borough | biais_avant | biais_apres | mae_avant | mae_apres | n_trips |
|---|---|---|---|---|---|---|
| duration_gbt-v1 | Manhattan | -0.89 | 2.06 | 4.29 | 3.77 | 3808084 |
| duration_gbt-v1 | Queens | -2.66 | 4.64 | 8.45 | 8.17 | 344098 |
| duration_gbt-v1 | Brooklyn | -0.79 | 1.16 | 8.92 | 7.73 | 77957 |
| duration_gbt-v1 | Bronx | 3.82 | 5.74 | 14.86 | 12.47 | 15173 |
| duration_gbt-v1 | Unknown | 0.09 | 3.5 | 9.9 | 8.85 | 10461 |
| duration_gbt-v1 | N/A | 2.58 | 7.07 | 14.03 | 13.22 | 769 |
| duration_gbt-v1 | Staten Island | 7.51 | 10.01 | 14.12 | 16.91 | 214 |
| duration_gbt-v1 | EWR | 9.19 | 21.17 | 23.54 | 24.29 | 76 |
| duration_gbt-v2 | Manhattan |  | -0.3 |  | 2.97 | 312837 |
| duration_gbt-v2 | Queens |  | -0.62 |  | 6.1 | 28657 |
| duration_gbt-v2 | Brooklyn |  | -0.63 |  | 7.7 | 9817 |
| duration_gbt-v2 | Bronx |  | 3.54 |  | 11.37 | 2326 |
| duration_gbt-v2 | Unknown |  | -0.27 |  | 7.53 | 721 |
| duration_gbt-v2 | N/A |  | 7.28 |  | 12.5 | 49 |
| duration_gbt-v2 | Staten Island |  | 3.77 |  | 11.57 | 33 |

## Q3 · Erreur par heure de la journée, semaine et week-end (quand le modèle est-il le moins fiable ?)

Chaque version sur toute sa période notée : pour comparer deux versions à période égale, voir Q1.

```sql
SELECT model_version, hour_of_day, ROUND(MAX(CASE WHEN day_type = 'semaine' THEN mae END), 2) AS mae_semaine, ROUND(MAX(CASE WHEN day_type = 'week-end' THEN mae END), 2) AS mae_weekend, ROUND(MAX(CASE WHEN day_type = 'semaine' THEN bias END), 2) AS biais_semaine, ROUND(MAX(CASE WHEN day_type = 'week-end' THEN bias END), 2) AS biais_weekend, SUM(n_trips) AS n_trips FROM cube_quality WHERE level = 'version×type_jour×heure' AND n_trips >= 10 GROUP BY model_version, hour_of_day ORDER BY model_version, hour_of_day
```

| model_version | hour_of_day | mae_semaine | mae_weekend | biais_semaine | biais_weekend | n_trips |
|---|---|---|---|---|---|---|
| duration_gbt-v1 | 0 | 3.48 | 3.61 | -0.31 | -0.04 | 126842 |
| duration_gbt-v1 | 1 | 3.23 | 2.95 | 0.08 | 0.74 | 78305 |
| duration_gbt-v1 | 2 | 3.15 | 2.64 | 0.37 | 0.34 | 49214 |
| duration_gbt-v1 | 3 | 3.14 | 2.63 | 0.19 | 0.17 | 31510 |
| duration_gbt-v1 | 4 | 3.68 | 3.12 | 0.44 | 0.08 | 23881 |
| duration_gbt-v1 | 5 | 4.14 | 3.85 | 0.49 | 0.15 | 25182 |
| duration_gbt-v1 | 6 | 4.12 | 3.74 | 0.74 | 0.86 | 54262 |
| duration_gbt-v1 | 7 | 4.34 | 3.45 | 0.71 | 0.78 | 109624 |
| duration_gbt-v1 | 8 | 4.32 | 3.33 | 0.63 | 0.56 | 153415 |
| duration_gbt-v1 | 9 | 4.57 | 3.37 | 0.75 | 0.73 | 169337 |
| duration_gbt-v1 | 10 | 5.14 | 3.41 | 0.27 | 0.66 | 186623 |
| duration_gbt-v1 | 11 | 5.55 | 3.82 | -0.09 | 0.52 | 206542 |
| duration_gbt-v1 | 12 | 5.65 | 4.24 | -0.2 | 0.67 | 226452 |
| duration_gbt-v1 | 13 | 5.71 | 4.52 | -0.69 | 0.34 | 234934 |
| duration_gbt-v1 | 14 | 5.99 | 4.79 | -0.77 | 0.22 | 253525 |
| duration_gbt-v1 | 15 | 5.84 | 4.96 | -0.65 | -0.24 | 267090 |
| duration_gbt-v1 | 16 | 5.74 | 5.36 | -0.6 | -0.79 | 269777 |
| duration_gbt-v1 | 17 | 5.28 | 5.57 | -0.58 | -1.13 | 292289 |
| duration_gbt-v1 | 18 | 4.65 | 5.21 | -0.84 | -0.99 | 309781 |
| duration_gbt-v1 | 19 | 4.16 | 4.93 | -0.65 | -0.78 | 271594 |
| duration_gbt-v1 | 20 | 3.83 | 4.46 | -0.57 | -0.69 | 246836 |
| duration_gbt-v1 | 21 | 3.79 | 4.28 | -0.59 | -0.75 | 252824 |
| duration_gbt-v1 | 22 | 3.81 | 4.22 | -0.43 | -0.37 | 232887 |
| duration_gbt-v1 | 23 | 3.72 | 4.13 | -0.32 | -0.17 | 184106 |
| duration_gbt-v2 | 0 | 2.92 | 2.65 | -0.05 | -0.56 | 9315 |
| duration_gbt-v2 | 1 | 2.83 | 2.49 | 0.51 | -0.34 | 5747 |
| duration_gbt-v2 | 2 | 2.9 | 2.5 | 0.08 | -0.13 | 3817 |
| duration_gbt-v2 | 3 | 3.07 | 2.59 | 0.41 | -0.01 | 2546 |
| duration_gbt-v2 | 4 | 3.68 | 3.15 | 0.47 | -0.2 | 2042 |
| duration_gbt-v2 | 5 | 3.8 | 3.48 | 0.65 | 0.09 | 2526 |
| duration_gbt-v2 | 6 | 3.95 | 3.61 | 0.37 | 0.7 | 5382 |
| duration_gbt-v2 | 7 | 4.07 | 3.33 | 0.21 | 0.43 | 10645 |
| duration_gbt-v2 | 8 | 3.95 | 3.08 | -0.17 | 0.53 | 14749 |
| duration_gbt-v2 | 9 | 3.86 | 3.07 | 0.03 | 0.41 | 14864 |
| duration_gbt-v2 | 10 | 3.98 | 2.89 | -0.16 | -0.11 | 14814 |
| duration_gbt-v2 | 11 | 3.98 | 2.82 | -0.35 | 0.0 | 15532 |
| duration_gbt-v2 | 12 | 3.85 | 3.06 | -0.23 | -0.12 | 17062 |
| duration_gbt-v2 | 13 | 3.82 | 3.32 | -0.21 | -0.47 | 18023 |
| duration_gbt-v2 | 14 | 4.11 | 3.39 | -0.4 | -0.47 | 19342 |
| duration_gbt-v2 | 15 | 4.09 | 3.42 | -0.5 | -0.34 | 20404 |
| duration_gbt-v2 | 16 | 3.84 | 3.6 | -0.44 | -0.02 | 21130 |
| duration_gbt-v2 | 17 | 3.62 | 3.29 | -0.41 | -0.27 | 24723 |
| duration_gbt-v2 | 18 | 3.24 | 3.17 | -0.71 | -0.31 | 27567 |
| duration_gbt-v2 | 19 | 3.01 | 3.14 | -0.68 | -0.09 | 24125 |
| duration_gbt-v2 | 20 | 2.77 | 3.0 | -0.51 | -0.04 | 21956 |
| duration_gbt-v2 | 21 | 2.78 | 3.06 | -0.54 | -0.25 | 22235 |
| duration_gbt-v2 | 22 | 2.98 | 2.97 | -0.32 | 0.2 | 20374 |
| duration_gbt-v2 | 23 | 3.0 | 2.83 | -0.45 | 0.05 | 15527 |

## Q4 · Zones à fort volume (≥ 10 000 trajets) où le modèle est le moins fiable (où réentraîner en priorité ?)

Le taux d'alerte n'est pas utilisé pour classer : avec les minimums de volume de D-06, il dépend surtout du trafic de la zone (les petites zones n'alertent presque jamais).

```sql
SELECT model_version, borough, zone, pu_zone_id, n_trips, ROUND(mae, 2) AS mae, ROUND(rmse, 2) AS rmse, ROUND(bias, 2) AS bias, ROUND(psi, 3) AS psi, ROUND(alert_rate * 100, 1) AS pct_heures_en_alerte FROM cube_quality WHERE level = 'version×zone' AND n_trips >= 10000 ORDER BY mae DESC LIMIT 10
```

| model_version | borough | zone | pu_zone_id | n_trips | mae | rmse | bias | psi | pct_heures_en_alerte |
|---|---|---|---|---|---|---|---|---|---|
| duration_gbt-v1 | Unknown | N/A | 264 | 10461 | 9.69 | 13.71 | 0.77 | 0.383 | 6.2 |
| duration_gbt-v1 | Queens | JFK Airport | 132 | 165112 | 8.61 | 12.67 | -1.22 | 0.205 | 91.8 |
| duration_gbt-v1 | Queens | East Elmhurst | 70 | 13014 | 8.35 | 12.14 | -1.4 | 0.874 | 30.4 |
| duration_gbt-v1 | Queens | LaGuardia Airport | 138 | 119678 | 7.86 | 11.63 | -1.68 | 0.474 | 91.7 |
| duration_gbt-v2 | Queens | JFK Airport | 132 | 11993 | 6.56 | 9.73 | -0.85 | 0.414 | 52.3 |
| duration_gbt-v1 | Manhattan | World Trade Center | 261 | 23402 | 5.33 | 8.04 | -0.28 | 0.438 | 12.8 |
| duration_gbt-v1 | Manhattan | Penn Station/Madison Sq West | 186 | 146223 | 5.23 | 7.61 | -0.58 | 0.26 | 83.6 |
| duration_gbt-v1 | Manhattan | Financial District South | 88 | 13251 | 5.22 | 8.29 | -0.28 | 0.614 | 13.4 |
| duration_gbt-v1 | Manhattan | East Harlem North | 74 | 10121 | 5.08 | 9.48 | 0.29 | 0.554 | 2.5 |
| duration_gbt-v1 | Manhattan | Times Sq/Theatre District | 230 | 142189 | 5.07 | 7.5 | -0.62 | 0.22 | 74.8 |

