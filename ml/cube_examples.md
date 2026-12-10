# Cube Spark SQL — requêtes d'exemple (T2.7)

Généré par `spark/gold/build_cube.py --source raw_all` à partir de `/opt/modelwatch/lakehouse/dev/gold_cube_quality`.
Cellules de moins de 10 trajets exclues (§0 RGPD). `bias` = prédit − réel (positif : le modèle surestime la durée).

## Q1 · Évolution hebdomadaire : erreur, biais et dérive (décision : examiner un changement de trafic)

Le biais change de signe et le PSI monte quand le trafic change, même si la MAE reste stable.

```sql
SELECT week, model_version, n_trips, ROUND(mae, 2) AS mae, ROUND(rmse, 2) AS rmse, ROUND(bias, 2) AS bias, ROUND(avg_actual_min, 2) AS duree_moy, ROUND(psi, 3) AS psi, alert_hours, ROUND(risk_mean, 3) AS risk_mean FROM cube_quality WHERE level = 'version×semaine' AND n_trips >= 10 ORDER BY model_version, week
```

| week | model_version | n_trips | mae | rmse | bias | duree_moy | psi | alert_hours | risk_mean |
|---|---|---|---|---|---|---|---|---|---|
| 2024-12-02 | duration_gbt-v1 | 675162 | 4.77 | 7.61 | -1.54 | 18.85 | 0.175 | 1713 | 0.588 |
| 2024-12-09 | duration_gbt-v1 | 975023 | 5.01 | 8.18 | -2.07 | 19.23 | 0.19 | 3688 | 0.616 |
| 2024-12-16 | duration_gbt-v1 | 880815 | 4.46 | 7.11 | -0.88 | 17.75 | 0.151 | 1230 | 0.592 |
| 2024-12-23 | duration_gbt-v1 | 535048 | 4.86 | 7.58 | 0.52 | 17.01 | 0.234 | 1772 | 0.595 |
| 2024-12-30 | duration_gbt-v1 | 586612 | 4.71 | 7.16 | 1.74 | 15.46 | 0.303 | 4159 | 0.582 |
| 2025-01-06 | duration_gbt-v1 | 729803 | 4.44 | 6.49 | 2.73 | 14.38 | 0.288 | 6119 | 0.593 |
| 2025-01-13 | duration_gbt-v1 | 824096 | 4.36 | 6.43 | 2.53 | 14.62 | 0.259 | 6253 | 0.603 |
| 2025-01-20 | duration_gbt-v1 | 820039 | 4.3 | 6.38 | 2.41 | 14.59 | 0.259 | 5578 | 0.588 |
| 2025-01-27 | duration_gbt-v1 | 845197 | 4.17 | 6.21 | 2.14 | 14.91 | 0.218 | 4840 | 0.603 |
| 2025-02-03 | duration_gbt-v1 | 858170 | 4.2 | 6.28 | 1.86 | 15.07 | 0.228 | 3937 | 0.599 |
| 2025-02-10 | duration_gbt-v1 | 904446 | 4.12 | 6.15 | 1.85 | 15.32 | 0.202 | 4328 | 0.607 |
| 2025-02-17 | duration_gbt-v1 | 839601 | 4.31 | 6.4 | 2.46 | 14.86 | 0.245 | 6073 | 0.608 |
| 2025-02-24 | duration_gbt-v1 | 619178 | 4.31 | 6.48 | 2.15 | 15.95 | 0.177 | 3646 | 0.637 |
| 2025-02-10 | duration_gbt-v2 | 904446 | 3.45 | 5.57 | -0.55 | 15.32 | 0.141 | 794 | 0.565 |
| 2025-02-17 | duration_gbt-v2 | 839601 | 3.33 | 5.38 | -0.07 | 14.86 | 0.138 | 389 | 0.547 |
| 2025-02-24 | duration_gbt-v2 | 619178 | 3.54 | 5.84 | -0.34 | 15.95 | 0.124 | 519 | 0.598 |

## Q2 · Biais par arrondissement, avant / après le 05/01/2025 (où le modèle s'est-il trompé de sens ?)

Semaines entières avant la semaine du 06/01/2025 contre semaines à partir du 06/01/2025, par version (une version entraînée après le 05/01 n'a pas de « avant »). Les versions ne couvrent pas forcément la même période : comparer v1 et v2 semaine par semaine avec Q1.

```sql
SELECT model_version, borough, ROUND(SUM(CASE WHEN week < '2025-01-06' THEN bias * n_with_actual END) / SUM(CASE WHEN week < '2025-01-06' THEN n_with_actual END), 2) AS biais_avant, ROUND(SUM(CASE WHEN week >= '2025-01-06' THEN bias * n_with_actual END) / SUM(CASE WHEN week >= '2025-01-06' THEN n_with_actual END), 2) AS biais_apres, ROUND(SUM(CASE WHEN week < '2025-01-06' THEN mae * n_with_actual END) / SUM(CASE WHEN week < '2025-01-06' THEN n_with_actual END), 2) AS mae_avant, ROUND(SUM(CASE WHEN week >= '2025-01-06' THEN mae * n_with_actual END) / SUM(CASE WHEN week >= '2025-01-06' THEN n_with_actual END), 2) AS mae_apres, SUM(n_trips) AS n_trips FROM cube_quality WHERE level = 'version×arrondissement×semaine' GROUP BY model_version, borough HAVING SUM(n_trips) >= 10 ORDER BY model_version, n_trips DESC
```

| model_version | borough | biais_avant | biais_apres | mae_avant | mae_apres | n_trips |
|---|---|---|---|---|---|---|
| duration_gbt-v1 | Manhattan | -0.62 | 2.06 | 4.28 | 3.77 | 9002617 |
| duration_gbt-v1 | Queens | -1.65 | 4.64 | 8.44 | 8.16 | 806714 |
| duration_gbt-v1 | Brooklyn | -0.74 | 0.95 | 8.96 | 7.83 | 213509 |
| duration_gbt-v1 | Bronx | 4.12 | 5.9 | 14.86 | 12.5 | 44982 |
| duration_gbt-v1 | Unknown | 0.36 | 3.63 | 9.82 | 9.03 | 23030 |
| duration_gbt-v1 | N/A | 2.45 | 5.21 | 14.14 | 13.93 | 1535 |
| duration_gbt-v1 | Staten Island | 7.48 | 8.16 | 14.68 | 16.2 | 637 |
| duration_gbt-v1 | EWR | 9.69 | 8.72 | 23.19 | 21.85 | 166 |
| duration_gbt-v2 | Manhattan |  | -0.31 |  | 2.98 | 2085210 |
| duration_gbt-v2 | Queens |  | -0.65 |  | 6.11 | 191113 |
| duration_gbt-v2 | Brooklyn |  | -0.69 |  | 7.71 | 66554 |
| duration_gbt-v2 | Bronx |  | 3.59 |  | 11.11 | 15137 |
| duration_gbt-v2 | Unknown |  | -0.53 |  | 7.72 | 4676 |
| duration_gbt-v2 | N/A |  | 4.49 |  | 13.75 | 297 |
| duration_gbt-v2 | Staten Island |  | 4.29 |  | 13.88 | 204 |
| duration_gbt-v2 | EWR |  | 26.35 |  | 32.45 | 34 |

## Q3 · Erreur par heure de la journée, semaine et week-end (quand le modèle est-il le moins fiable ?)

Chaque version sur toute sa période notée : pour comparer deux versions à période égale, voir Q1.

```sql
SELECT model_version, hour_of_day, ROUND(MAX(CASE WHEN day_type = 'semaine' THEN mae END), 2) AS mae_semaine, ROUND(MAX(CASE WHEN day_type = 'week-end' THEN mae END), 2) AS mae_weekend, ROUND(MAX(CASE WHEN day_type = 'semaine' THEN bias END), 2) AS biais_semaine, ROUND(MAX(CASE WHEN day_type = 'week-end' THEN bias END), 2) AS biais_weekend, SUM(n_trips) AS n_trips FROM cube_quality WHERE level = 'version×type_jour×heure' AND n_trips >= 10 GROUP BY model_version, hour_of_day ORDER BY model_version, hour_of_day
```

| model_version | hour_of_day | mae_semaine | mae_weekend | biais_semaine | biais_weekend | n_trips |
|---|---|---|---|---|---|---|
| duration_gbt-v1 | 0 | 3.49 | 3.31 | 0.06 | 0.85 | 292245 |
| duration_gbt-v1 | 1 | 3.46 | 2.88 | -0.09 | 1.08 | 188977 |
| duration_gbt-v1 | 2 | 3.34 | 2.57 | 0.0 | 0.46 | 124016 |
| duration_gbt-v1 | 3 | 3.36 | 2.6 | -0.06 | 0.17 | 79416 |
| duration_gbt-v1 | 4 | 3.77 | 3.02 | 0.52 | 0.2 | 58360 |
| duration_gbt-v1 | 5 | 4.07 | 3.79 | 0.71 | 0.5 | 63167 |
| duration_gbt-v1 | 6 | 4.17 | 3.77 | 0.91 | 1.32 | 137839 |
| duration_gbt-v1 | 7 | 4.36 | 3.5 | 0.96 | 1.01 | 279065 |
| duration_gbt-v1 | 8 | 4.26 | 3.38 | 0.92 | 0.78 | 388444 |
| duration_gbt-v1 | 9 | 4.49 | 3.43 | 1.3 | 1.09 | 408910 |
| duration_gbt-v1 | 10 | 4.93 | 3.48 | 1.34 | 1.24 | 432358 |
| duration_gbt-v1 | 11 | 5.26 | 3.87 | 1.43 | 1.44 | 469234 |
| duration_gbt-v1 | 12 | 5.4 | 4.32 | 1.67 | 1.84 | 514704 |
| duration_gbt-v1 | 13 | 5.41 | 4.5 | 1.5 | 1.76 | 538328 |
| duration_gbt-v1 | 14 | 5.72 | 4.81 | 1.59 | 1.85 | 580536 |
| duration_gbt-v1 | 15 | 5.66 | 4.93 | 1.71 | 1.7 | 614052 |
| duration_gbt-v1 | 16 | 5.63 | 5.11 | 1.88 | 1.55 | 625051 |
| duration_gbt-v1 | 17 | 5.06 | 5.16 | 1.68 | 1.39 | 708321 |
| duration_gbt-v1 | 18 | 4.26 | 4.73 | 1.01 | 1.23 | 760283 |
| duration_gbt-v1 | 19 | 3.91 | 4.54 | 0.99 | 1.12 | 651824 |
| duration_gbt-v1 | 20 | 3.61 | 4.22 | 0.9 | 0.74 | 587175 |
| duration_gbt-v1 | 21 | 3.51 | 3.97 | 0.71 | 0.46 | 606637 |
| duration_gbt-v1 | 22 | 3.61 | 3.9 | 0.68 | 0.8 | 556223 |
| duration_gbt-v1 | 23 | 3.57 | 3.84 | 0.71 | 0.98 | 428025 |
| duration_gbt-v2 | 0 | 2.95 | 2.74 | -0.05 | -0.56 | 61939 |
| duration_gbt-v2 | 1 | 2.89 | 2.48 | 0.32 | -0.34 | 38415 |
| duration_gbt-v2 | 2 | 2.85 | 2.43 | 0.01 | -0.17 | 25501 |
| duration_gbt-v2 | 3 | 3.32 | 2.62 | 0.22 | -0.14 | 16887 |
| duration_gbt-v2 | 4 | 3.73 | 3.04 | 0.55 | -0.07 | 13719 |
| duration_gbt-v2 | 5 | 3.77 | 3.6 | 0.52 | -0.01 | 16690 |
| duration_gbt-v2 | 6 | 3.87 | 3.38 | 0.45 | 0.47 | 35927 |
| duration_gbt-v2 | 7 | 4.08 | 3.42 | 0.09 | 0.79 | 70968 |
| duration_gbt-v2 | 8 | 3.93 | 3.23 | -0.24 | 0.64 | 98376 |
| duration_gbt-v2 | 9 | 3.88 | 3.12 | -0.03 | 0.28 | 99118 |
| duration_gbt-v2 | 10 | 4.0 | 2.84 | -0.24 | -0.01 | 98646 |
| duration_gbt-v2 | 11 | 3.99 | 2.96 | -0.33 | -0.11 | 103511 |
| duration_gbt-v2 | 12 | 3.9 | 3.1 | -0.31 | -0.16 | 113675 |
| duration_gbt-v2 | 13 | 3.86 | 3.31 | -0.28 | -0.41 | 120214 |
| duration_gbt-v2 | 14 | 4.12 | 3.45 | -0.4 | -0.33 | 128853 |
| duration_gbt-v2 | 15 | 4.09 | 3.45 | -0.51 | -0.29 | 136196 |
| duration_gbt-v2 | 16 | 3.94 | 3.48 | -0.51 | 0.01 | 140876 |
| duration_gbt-v2 | 17 | 3.61 | 3.39 | -0.42 | -0.29 | 165088 |
| duration_gbt-v2 | 18 | 3.25 | 3.19 | -0.72 | -0.25 | 183883 |
| duration_gbt-v2 | 19 | 2.97 | 3.2 | -0.64 | -0.25 | 161010 |
| duration_gbt-v2 | 20 | 2.76 | 2.97 | -0.52 | -0.15 | 146403 |
| duration_gbt-v2 | 21 | 2.79 | 2.99 | -0.57 | -0.2 | 148107 |
| duration_gbt-v2 | 22 | 2.94 | 2.93 | -0.35 | 0.18 | 135886 |
| duration_gbt-v2 | 23 | 2.96 | 2.83 | -0.39 | 0.04 | 103337 |

## Q4 · Zones à fort volume (≥ 10 000 trajets) où le modèle est le moins fiable (où réentraîner en priorité ?)

Le taux d'alerte n'est pas utilisé pour classer : avec les minimums de volume de D-06, il dépend surtout du trafic de la zone (les petites zones n'alertent presque jamais).

```sql
SELECT model_version, borough, zone, pu_zone_id, n_trips, ROUND(mae, 2) AS mae, ROUND(rmse, 2) AS rmse, ROUND(bias, 2) AS bias, ROUND(psi, 3) AS psi, ROUND(alert_rate * 100, 1) AS pct_heures_en_alerte FROM cube_quality WHERE level = 'version×zone' AND n_trips >= 10000 ORDER BY mae DESC LIMIT 10
```

| model_version | borough | zone | pu_zone_id | n_trips | mae | rmse | bias | psi | pct_heures_en_alerte |
|---|---|---|---|---|---|---|---|---|---|
| duration_gbt-v1 | Unknown | N/A | 264 | 23030 | 9.35 | 12.77 | 2.31 | 0.546 | 58.2 |
| duration_gbt-v1 | Queens | JFK Airport | 132 | 376173 | 8.64 | 12.13 | 2.28 | 0.196 | 94.2 |
| duration_gbt-v1 | Brooklyn | Crown Heights North | 61 | 10183 | 8.18 | 12.21 | -0.85 | 1.029 | 2.2 |
| duration_gbt-v1 | Queens | East Elmhurst | 70 | 28227 | 8.15 | 11.2 | 2.37 | 0.81 | 89.7 |
| duration_gbt-v1 | Queens | LaGuardia Airport | 138 | 262644 | 7.63 | 10.61 | 2.28 | 0.494 | 93.3 |
| duration_gbt-v2 | Queens | JFK Airport | 132 | 80790 | 6.52 | 9.73 | -0.92 | 0.126 | 81.5 |
| duration_gbt-v1 | Manhattan | Washington Heights South | 244 | 10823 | 6.13 | 9.92 | 1.66 | 0.772 | 8.8 |
| duration_gbt-v1 | Manhattan | Central Harlem North | 42 | 18052 | 6.11 | 10.18 | 0.84 | 0.556 | 10.6 |
| duration_gbt-v1 | Queens | Sunnyside | 226 | 12130 | 5.88 | 8.9 | 0.83 | 0.49 | 1.5 |
| duration_gbt-v1 | Queens | Astoria | 7 | 10263 | 5.87 | 9.41 | 1.24 | 0.839 | 3.1 |

