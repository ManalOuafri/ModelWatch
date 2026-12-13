# Dashboard Superset « ModelWatch — décisions » (T2.8)

Dashboard métier sur le schéma `serving` (rôle `mw_lecture`, vues masquées < 10 trajets).
Un graphique par KPI → décision (§0 de tasks.md), avec des filtres zone / période / version.
Durée : ~20 min dans l'interface. À la fin, l'export ZIP va dans ce dossier.

## 0. Prérequis

1. `.env` : `PG_ROLE_LECTURE_PASSWORD` rempli.
2. Publication faite au moins une fois (crée `serving.*`, les vues et les rôles) :
   ```bash
   docker compose -f docker/compose.core.yml exec spark-master spark-submit scripts/publish_serving.py
   ```
   (ou le DAG `modelwatch_publication` dans Airflow).
3. Superset : http://localhost:8088, compte `admin`.

## 1. Connexion à la base

*Settings → Database Connections → + Database → PostgreSQL*, puis « Connect this database with a SQLAlchemy URI string instead » :

```
postgresql://mw_lecture:<PG_ROLE_LECTURE_PASSWORD>@ops-postgres:5432/modelwatch
```

Nom affiché : `ModelWatch serving`. *Test connection* → *Connect*.
(Si le mot de passe contient des caractères spéciaux, les encoder : `@` → `%40`, `:` → `%3A`, `/` → `%2F`.)

## 2. Datasets

*Datasets → + Dataset*, base `ModelWatch serving`, schéma `serving` :

| Dataset | Colonne temporelle |
|---|---|
| `v_kpi_daily` | `day` |
| `v_monitoring_zone` | `window_start` |
| `v_alerts` | `window_start` |
| `v_model_versions` | `trained_at` |

## 3. Graphiques (un par KPI → décision)

| # | Nom | Type | Dataset | Réglages | Décision |
|---|---|---|---|---|---|
| 1 | MAE par version et par jour | Line Chart | `v_kpi_daily` | X : `day` (jour) · Métrique : `AVG(mae)` · Dimension : `model_version` · Annotation : ligne `AVG(mae_threshold)` | **Promouvoir une version** (v2 sous v1 après le 20/01) |
| 2 | Dérive des données (PSI) | Line Chart | `v_kpi_daily` | X : `day` · Métriques : `AVG(psi_moyen)`, `MAX(psi_max)` · Filtre `model_version = duration_gbt-v1` | **Examiner un changement de trafic** (saut après le 05/01/2025) |
| 3 | Risque de dégradation (modèle 2) | Big Number with Trendline | `v_kpi_daily` | Métrique : `AVG(risque_moyen)` · X : `day` | **Planifier un réentraînement** (seuil 0,7) |
| 4 | Heures en alerte | Bar Chart | `v_kpi_daily` | X : `day` · Métrique : `SUM(heures_en_alerte)` · Dimension : `model_version` | **Suspendre le modèle** si l'alerte dure |
| 5 | MAE par zone (carte de chaleur) | Heatmap | `v_monitoring_zone` | X : `window_start` (jour) · Y : `zone` · Métrique : `AVG(mae)` · Filtre `pu_zone_id != 0` · Row limit 50 zones | localiser où le modèle se trompe |
| 6 | Zones à examiner | Table | `v_alerts` | Colonnes : `window_start`, `zone`, `borough`, `n_trips`, `mae`, `mae_threshold`, `psi`, `risk_score` · Tri `window_start` desc | liste d'action |
| 7 | Versions du modèle | Table | `v_model_versions` | toutes les colonnes | statut production / candidate / retired |

Conseil : pour les graphiques 1 à 4, régler *Time range* sur `2024-12-04 ≤ col < 2025-03-01`.

## 4. Dashboard et filtres

*Dashboards → + Dashboard* : « ModelWatch — décisions ». Disposition :

- ligne 1 : (3) risque, (4) heures en alerte, (7) versions ;
- ligne 2 : (1) MAE par version, (2) PSI ;
- ligne 3 : (5) carte de chaleur, (6) zones à examiner.

Ajouter un texte (Markdown) en haut :

> **KPI → décision.** MAE sous le seuil et plus basse qu'en production → *promouvoir* ·
> PSI > 0,1 → *examiner le trafic* · risque > 0,7 → *planifier un réentraînement* ·
> alerte qui dure → *suspendre le modèle*.

*Filters* (barre de gauche) : **Version** (`model_version`), **Zone** (`zone`, dataset `v_monitoring_zone`),
**Arrondissement** (`borough`), **Période** (time range). Les appliquer à tous les graphiques
dont le dataset a la colonne.

## 5. Rôles (T2.10)

- *Settings → List Users* : créer un utilisateur `responsable_mlops` avec le rôle **Gamma**
  (lecture des dashboards, pas d'accès SQL Lab) ;
- *Settings → List Roles → Gamma* : ajouter `datasource access on [ModelWatch serving]...` pour les 4 datasets
  et `can read on Dashboard`.

## 6. Export (Fini quand : « s'importe sur une installation propre »)

*Dashboards → ⋮ → Export* → enregistrer le ZIP ici : `dashboards/superset/modelwatch_dashboard.zip`.
Import sur une installation propre : *Dashboards → Import dashboard*, donner le mot de passe
`mw_lecture` quand Superset le demande.
