"""Crée le dashboard Superset « ModelWatch — décisions » (T2.8) par l'API REST, puis l'exporte.
Lancé dans le conteneur superset : python /tmp/superset_setup.py

Design « salle de décision » : en tête, une recommandation calculée sur les 7 derniers jours ; puis le dashboard
se lit de haut en bas en 6 chapitres, chacun relié à une décision : les données sont-elles fiables (quarantaine,
Great Expectations, fraîcheur), suspendre, promouvoir, comprendre (biais, dérive, risque), localiser, agir.
La version en production est lue dans le registre (status = 'production'), jamais codée en dur.
Système visuel commun avec Grafana : v1 = indigo, v2 = sarcelle, seuil = rouge pointillé,
statuts vert / ambre / rouge, jaune taxi comme signature.

Idempotent : supprime d'abord le dashboard, les graphiques et la couche d'annotations ModelWatch."""
import json, os, sys, time
import requests

BASE = "http://localhost:8088"
s = requests.Session()
for i in range(60):
    try:
        if s.get(f"{BASE}/health", timeout=5).ok:
            break
    except Exception:
        pass
    time.sleep(5)
tok = s.post(f"{BASE}/api/v1/security/login", json={"username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
             "provider": "db", "refresh": True}).json()["access_token"]
s.headers["Authorization"] = f"Bearer {tok}"
s.headers["X-CSRFToken"] = s.get(f"{BASE}/api/v1/security/csrf_token/").json()["result"]
s.headers["Referer"] = BASE


def ok(r):
    if r.status_code >= 300:
        print("ERREUR", r.request.method, r.url, r.status_code, r.text[:800]); sys.exit(1)
    return r.json() if r.text else {}


def all_items(endpoint):
    return ok(s.get(f"{BASE}/api/v1/{endpoint}/?q=(page_size:100)"))["result"]


# ---------------------------------------------------------------- système visuel (commun avec Grafana)
INK, MUTED = "#1C1A16", "#6E675B"
V1, V2 = "#2F4A8C", "#2C8770"          # v1 marine, v2 sapin : la couleur suit la version partout
RED, AMBER, GREEN = "#BF4338", "#C4851A", "#3A8A57"
TAXI = "#E6A100"
V1_ID, V2_ID = "duration_gbt-v1", "duration_gbt-v2"

# ---------------------------------------------------------------- nettoyage (idempotence)
CHART_TAG = "modelwatch-dashboard"
for d in all_items("dashboard"):
    if d.get("slug") == "modelwatch":
        ok(s.delete(f"{BASE}/api/v1/dashboard/{d['id']}"))
charts_q = ok(s.get(f"{BASE}/api/v1/chart/?q=(columns:!(id,slice_name,description),page_size:100)"))["result"]
for c in charts_q:
    if c["slice_name"].startswith("MW · ") or c.get("description") == CHART_TAG:
        ok(s.delete(f"{BASE}/api/v1/chart/{c['id']}"))
for layer in all_items("annotation_layer"):
    if layer["name"] == "ModelWatch · événements":
        for a in ok(s.get(f"{BASE}/api/v1/annotation_layer/{layer['id']}/annotation/?q=(page_size:100)"))["result"]:
            ok(s.delete(f"{BASE}/api/v1/annotation_layer/{layer['id']}/annotation/{a['id']}"))
        ok(s.delete(f"{BASE}/api/v1/annotation_layer/{layer['id']}"))

# ---------------------------------------------------------------- base
pw = os.environ["PG_ROLE_LECTURE_PASSWORD"]
uri = f"postgresql://mw_lecture:{pw}@ops-postgres:5432/modelwatch"
db = next((d for d in all_items("database") if d["database_name"] == "ModelWatch serving"), None)
if db:
    db_id = db["id"]
    ok(s.put(f"{BASE}/api/v1/database/{db_id}", json={"sqlalchemy_uri": uri}))
else:
    db_id = ok(s.post(f"{BASE}/api/v1/database/", json={"database_name": "ModelWatch serving", "sqlalchemy_uri": uri,
                                                        "expose_in_sqllab": True}))["id"]
print("base", db_id)


def sql(query):
    """Petite requête de lecture (seuils, dates) via SQL Lab ; None si indisponible."""
    r = s.post(f"{BASE}/api/v1/sqllab/execute/", json={"database_id": db_id, "sql": query, "schema": "serving",
                                                       "runAsync": False, "json": True})
    try:
        return r.json()["data"]
    except Exception:
        return None


thr = {row["model_version"]: row["mae_threshold"]
       for row in (sql("SELECT model_version, mae_threshold FROM serving.v_model_versions "
                       "WHERE model_type = 'regression'") or [])}
print("seuils", thr)

# ---------------------------------------------------------------- datasets + libellés lisibles
LABELS = {
    "v_kpi_daily": {"day": "Jour", "model_version": "Version", "status": "Statut", "n_trips": "Trajets",
                    "mae": "MAE (min)", "rmse": "RMSE (min)", "psi_moyen": "PSI moyen", "psi_max": "PSI max",
                    "risque_moyen": "Risque moyen", "risque_max": "Risque max",
                    "heures_en_alerte": "Heures en alerte", "heures": "Heures", "mae_threshold": "Seuil (min)"},
    "v_kpi_hourly": {"window_start": "Heure", "model_version": "Version", "status": "Statut", "n_trips": "Trajets",
                     "mae": "MAE (min)", "psi": "PSI", "risk_score": "Risque", "alert": "Alerte",
                     "mae_threshold": "Seuil (min)"},
    "v_monitoring_zone": {"window_start": "Heure", "zone": "Zone", "borough": "Arrondissement",
                          "model_version": "Version", "n_trips": "Trajets", "mae": "MAE (min)", "psi": "PSI",
                          "risk_score": "Risque", "alert": "Alerte", "mae_threshold": "Seuil (min)"},
    "v_alerts": {"window_start": "Heure", "zone": "Zone", "borough": "Arrondissement", "model_version": "Version",
                 "n_trips": "Trajets", "mae": "MAE (min)", "mae_threshold": "Seuil (min)", "psi": "PSI",
                 "risk_score": "Risque"},
    "v_model_versions": {"model_version": "Version", "model_type": "Type", "status": "Statut",
                         "trained_at": "Entraînée le", "train_period": "Période d'entraînement",
                         "mae_test": "MAE test (min)", "rmse_test": "RMSE test (min)",
                         "mae_threshold": "Seuil d'alerte (min)", "f1_test": "F1 test", "pr_auc_test": "PR-AUC test"},
    "v_predictions_hourly": {"hour_start": "Heure", "model_version": "Version", "n_trips": "Trajets",
                             "mae": "MAE (min)", "bias": "Biais (min)"},
    "v_quality_daily": {"day": "Jour", "source": "Chemin", "n_valid": "Valides", "n_rejected": "Rejetés",
                        "n_received": "Reçus", "reject_rate": "Taux de rejet"},
    "v_quality_reasons": {"source": "Chemin", "reason": "Règle", "n": "Lignes rejetées", "share": "Part"},
    "mw_fraicheur": {"chemin": "Chemin", "dernier": "Dernier trajet", "trajets": "Trajets en Silver"},
    "v_freshness": {"source": "Chemin", "last_pickup_ts": "Dernier trajet", "last_ingestion_ts": "Dernière ingestion",
                    "n_trips": "Trajets en Silver"},
    "v_quality_checks": {"checked_at": "Contrôlé le", "suite": "Suite", "rule": "Règle", "description": "Attente",
                         "success": "Réussi", "unexpected": "Lignes en défaut", "element_count": "Lignes contrôlées"},
}

# Jeux de données virtuels (SQL sur les vues masquées) : situation des 7 derniers jours et recommandation.
SITUATION_SQL = """
WITH last AS (SELECT MAX(day) AS d FROM serving.v_kpi_daily),
k AS (
  SELECT k.*, CASE WHEN k.day > l.d - 7 THEN 'now' WHEN k.day > l.d - 14 THEN 'prev' END AS win
  FROM serving.v_kpi_daily k CROSS JOIN last l WHERE LEFT(k.model_version, 9) = 'duration_'),
b AS (
  SELECT CAST(hour_start AS date) AS day, model_version,
         SUM(bias * n_with_actual) AS sb, SUM(n_with_actual) AS nb
  FROM serving.v_predictions_hourly GROUP BY 1, 2)
SELECT k.model_version, MAX(k.status) AS status, MAX(k.mae_threshold) AS mae_threshold,
  (SELECT d FROM last) AS last_day,
  SUM(CASE WHEN win = 'now'  THEN k.mae * k.n_trips END) / NULLIF(SUM(CASE WHEN win = 'now'  AND k.mae IS NOT NULL THEN k.n_trips END), 0) AS mae_7d,
  SUM(CASE WHEN win = 'prev' THEN k.mae * k.n_trips END) / NULLIF(SUM(CASE WHEN win = 'prev' AND k.mae IS NOT NULL THEN k.n_trips END), 0) AS mae_prev_7d,
  SUM(CASE WHEN win = 'now'  THEN k.heures_en_alerte END)::float / NULLIF(SUM(CASE WHEN win = 'now'  THEN k.heures END), 0) AS alert_7d,
  SUM(CASE WHEN win = 'prev' THEN k.heures_en_alerte END)::float / NULLIF(SUM(CASE WHEN win = 'prev' THEN k.heures END), 0) AS alert_prev_7d,
  AVG(CASE WHEN win = 'now' THEN k.psi_moyen END) AS psi_7d,
  AVG(CASE WHEN win = 'now' THEN k.risque_moyen END) AS risk_7d,
  AVG(CASE WHEN win = 'prev' THEN k.risque_moyen END) AS risk_prev_7d,
  SUM(CASE WHEN win = 'now'  THEN b.sb END) / NULLIF(SUM(CASE WHEN win = 'now'  THEN b.nb END), 0) AS bias_7d,
  SUM(CASE WHEN win = 'prev' THEN b.sb END) / NULLIF(SUM(CASE WHEN win = 'prev' THEN b.nb END), 0) AS bias_prev_7d
FROM k LEFT JOIN b ON b.day = k.day AND b.model_version = k.model_version
GROUP BY k.model_version
"""


def fr(expr, fmt="FM990.00"):
    return f"REPLACE(TO_CHAR({expr}, '{fmt}'), '.', ',')"


RECO_CORE = f"""
WITH s AS ({SITUATION_SQL}),
p AS (SELECT * FROM s WHERE status = 'production' ORDER BY model_version DESC LIMIT 1),
c AS (SELECT * FROM s WHERE status = 'candidate' AND mae_7d IS NOT NULL ORDER BY model_version DESC LIMIT 1)
SELECT
  CASE WHEN c.mae_7d < p.mae_7d * 0.95 AND COALESCE(c.alert_7d, 1) < 0.10 THEN 'PROMOUVOIR'
       WHEN p.alert_7d > 0.30 THEN 'REENTRAINER'
       WHEN p.psi_7d > 0.25 THEN 'EXAMINER'
       ELSE 'CONSERVER' END AS code,
  p.model_version AS production, c.model_version AS candidate,
  'Semaine du ' || TO_CHAR(p.last_day - 6, 'DD/MM') || ' au ' || TO_CHAR(p.last_day, 'DD/MM/YYYY') AS periode,
  {fr('p.mae_7d')} AS mae_prod, {fr('c.mae_7d')} AS mae_cand,
  {fr('100 * (1 - c.mae_7d / NULLIF(p.mae_7d, 0))', 'FM990')} AS gain_pct,
  {fr('100 * p.alert_7d', 'FM990')} AS alert_prod, {fr('100 * c.alert_7d', 'FM990')} AS alert_cand,
  {fr('p.bias_7d', 'FMS990.00')} AS bias_prod, {fr('c.bias_7d', 'FMS990.00')} AS bias_cand,
  {fr('p.psi_7d')} AS psi_prod,
  {fr('p.mae_threshold')} AS seuil_prod, {fr('c.mae_threshold')} AS seuil_cand
FROM p LEFT JOIN c ON TRUE
"""
RECO_SQL = f"""
WITH r AS ({RECO_CORE}), lignes AS (
SELECT 0 AS ord, periode AS texte FROM r
UNION ALL SELECT 1, CASE code WHEN 'PROMOUVOIR' THEN 'Promouvoir ' || candidate || ' en production'
                              WHEN 'REENTRAINER' THEN 'Réentraîner ' || production
                              WHEN 'EXAMINER' THEN 'Examiner la dérive des données'
                              ELSE 'Conserver ' || production END FROM r
UNION ALL SELECT 2, CASE code
    WHEN 'PROMOUVOIR' THEN 'Pourquoi : la candidate se trompe de ' || gain_pct || ' ¤ de moins que la production, '
                           || 'avec seulement ' || COALESCE(alert_cand, '0') || ' ¤ d''heures en alerte.'
    WHEN 'REENTRAINER' THEN 'Pourquoi : la production est en alerte ' || alert_prod || ' ¤ du temps (plus de 30) '
                            || 'et aucune candidate ne fait mieux.'
    WHEN 'EXAMINER' THEN 'Pourquoi : PSI moyen de ' || psi_prod || ', au-dessus de 0,25 : les trajets ont changé.'
    ELSE 'Pourquoi : erreur sous le seuil, peu d''alertes et pas de dérive forte.' END FROM r
UNION ALL SELECT 3, 'Production · ' || production || ' : MAE ' || mae_prod || ' min (seuil ' || seuil_prod || ') · '
                    || alert_prod || ' ¤ d''heures en alerte · biais ' || bias_prod || ' min' FROM r
UNION ALL SELECT 4, 'Candidate · ' || candidate || ' : MAE ' || mae_cand || ' min (seuil ' || seuil_cand || ') · '
                    || COALESCE(alert_cand, '0') || ' ¤ d''heures en alerte · biais ' || bias_cand || ' min'
          FROM r WHERE candidate IS NOT NULL
UNION ALL SELECT 5, 'Règle : promouvoir si la candidate fait au moins 5 ¤ de mieux avec moins de 10 ¤ '
                    || 'd''heures en alerte ; sinon réentraîner au-delà de 30 ¤ d''heures en alerte ; '
                    || 'sinon examiner si PSI > 0,25 ; sinon conserver.')
-- « ¤ » devient le signe pour cent ici : écrit en clair, il gêne l'exécution des graphiques (paramètres psycopg2)
SELECT ord, REPLACE(texte, '¤', CHR(37)) AS texte FROM lignes
"""
FRESH_SQL = """
SELECT CASE source WHEN 'batch' THEN 'Historique (batch)' ELSE 'Temps réel (CDC)' END AS chemin,
       TO_CHAR(last_pickup_ts, 'DD/MM/YY HH24:MI') AS dernier,
       REPLACE(TO_CHAR(n_trips, 'FM999G999G999'), ',', ' ') AS trajets, source
FROM serving.v_freshness
"""
PROD_REG = ("JOIN serving.v_model_versions v ON v.model_version = p.model_version "
            "AND v.model_type = 'regression' AND v.status = '{}'")
# Entonnoir du temps réel 2025 (une seule période) : du CDC au modèle, chaque étape est un sous-ensemble de la précédente.
FUNNEL_SQL = f"""
SELECT 1 AS ord, '1 · Reçus (CDC → Bronze)' AS etape, SUM(n_valid + n_rejected) AS n
  FROM serving.v_quality_daily WHERE source = 'stream'
UNION ALL SELECT 2, '2 · Valides (Silver)', SUM(n_valid) FROM serving.v_quality_daily WHERE source = 'stream'
UNION ALL SELECT 3, '3 · Notés par la production', SUM(p.n_trips)
          FROM serving.v_predictions_hourly p {PROD_REG.format('production')} WHERE p.hour_start >= '2025-01-01'
UNION ALL SELECT 4, '4 · Notés aussi par la candidate (depuis le 10/02)', SUM(p.n_trips)
          FROM serving.v_predictions_hourly p {PROD_REG.format('candidate')} WHERE p.hour_start >= '2025-01-01'
"""
# Profil horaire du biais de la production, avant / après le péage de Manhattan (05/01/2025).
PROFILE_SQL = f"""
SELECT CAST(EXTRACT(hour FROM p.hour_start) AS int) AS heure,
       CASE WHEN p.hour_start < '2025-01-05' THEN 'avant' ELSE 'apres' END AS periode,
       SUM(p.bias * p.n_with_actual) AS sb, SUM(p.mae * p.n_with_actual) AS sm, SUM(p.n_with_actual) AS nb
FROM serving.v_predictions_hourly p {PROD_REG.format('production')}
GROUP BY 1, 2
"""
VIRTUAL = {"mw_entonnoir": FUNNEL_SQL, "mw_profil_heure": PROFILE_SQL, "mw_situation_7j": SITUATION_SQL, "mw_recommandation": RECO_SQL, "mw_fraicheur": FRESH_SQL}

existing = {(d["schema"], d["table_name"]): d["id"] for d in all_items("dataset")}
ds = {}
for t in list(LABELS) + list(VIRTUAL):
    if ("serving", t) in existing:
        ds[t] = existing[("serving", t)]
        if t in VIRTUAL:
            ok(s.put(f"{BASE}/api/v1/dataset/{ds[t]}", json={"sql": VIRTUAL[t]}))
        ok(s.put(f"{BASE}/api/v1/dataset/{ds[t]}/refresh"))
    else:
        body = {"database": db_id, "schema": "serving", "table_name": t}
        if t in VIRTUAL:
            body["sql"] = VIRTUAL[t]
        ds[t] = ok(s.post(f"{BASE}/api/v1/dataset/", json=body))["id"]
        if t in VIRTUAL:
            ok(s.put(f"{BASE}/api/v1/dataset/{ds[t]}/refresh"))
    if t in LABELS:
        cols = ok(s.get(f"{BASE}/api/v1/dataset/{ds[t]}"))["result"]["columns"]
        keep = ("id", "column_name", "type", "is_dttm", "groupby", "filterable", "expression", "description")
        new_cols = [{**{k: c.get(k) for k in keep if c.get(k) is not None},
                     "verbose_name": LABELS[t].get(c["column_name"], c.get("verbose_name"))} for c in cols]
        ok(s.put(f"{BASE}/api/v1/dataset/{ds[t]}", json={"columns": new_cols}))
print("datasets", ds)

# ---------------------------------------------------------------- événements (annotations natives)
layer_id = ok(s.post(f"{BASE}/api/v1/annotation_layer/", json={"name": "ModelWatch · événements",
                                                               "descr": "Repères du projet"}))["id"]
for label, start, descr in (("Péage de Manhattan", "2025-01-05 00:00:00", "Congestion pricing : le trafic change"),
                            ("v2 notée en parallèle", "2025-02-10 00:00:00", "duration_gbt-v2 comparée à v1")):
    ok(s.post(f"{BASE}/api/v1/annotation_layer/{layer_id}/annotation/",
              json={"short_descr": label, "long_descr": descr, "start_dttm": start, "end_dttm": start}))

# ---------------------------------------------------------------- état du moment (couleurs et évolutions des tuiles)
# Superset 4.1 ne colore pas un grand nombre selon sa valeur : on lit les valeurs ici et on choisit la couleur d'après
# les seuils. Elles sont donc figées à la construction : relancer ce script après chaque publish_serving (idempotent).
def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def frn(x, d=2, sign=False):
    return "—" if x is None else (f"{x:+.{d}f}" if sign else f"{x:.{d}f}").replace(".", ",").replace("-", "−")


LEVEL = {0: (GREEN, "Stable"), 1: (AMBER, "À surveiller"), 2: (RED, "Alerte")}


def level(x, warn, crit):
    return None if x is None else (2 if x >= crit else 1 if x >= warn else 0)


sit = {r["model_version"]: {k: num(v) if k not in ("model_version", "status", "last_day") else v for k, v in r.items()}
       for r in (sql(SITUATION_SQL) or [])}
prod = next((r for r in sit.values() if r["status"] == "production"), {})
PROD_ID = prod.get("model_version", V1_ID)
last_day = str(prod.get("last_day") or "")[:10]
WIN = f"{last_day[8:10]}/{last_day[5:7]}" if last_day else ""
cause = (sql("SELECT SUM(CASE WHEN alert AND mae > mae_threshold THEN 1 ELSE 0 END) AS e, "
             "SUM(CASE WHEN alert THEN 1 ELSE 0 END) AS a FROM serving.v_kpi_hourly "
             f"WHERE model_version = '{PROD_ID}' AND CAST(window_start AS date) > "
             f"(SELECT MAX(CAST(window_start AS date)) FROM serving.v_kpi_hourly) - 7") or [{}])[0]
n_alert, n_err = num(cause.get("a")) or 0, num(cause.get("e")) or 0
share_bias = (n_alert - n_err) / n_alert if n_alert else None
qual = {r["source"]: num(r["rate"]) for r in (sql(
    "SELECT source, SUM(n_rejected) * 1.0 / NULLIF(SUM(n_received), 0) AS rate FROM serving.v_quality_daily "
    "GROUP BY source") or [])}
ge = (sql("SELECT AVG(CASE WHEN success THEN 1.0 ELSE 0 END) AS ok, COUNT(*) AS n "
          "FROM serving.v_quality_checks") or [{}])[0]
ge_n = int(num(ge.get("n")) or 0)
ge_ok = num(ge.get("ok"))
thr_p = thr.get(PROD_ID)
lv = {
    "mae": level(prod.get("mae_7d") / thr_p if prod.get("mae_7d") and thr_p else None, 0.8, 1.0),
    "alert": level(prod.get("alert_7d"), 0.10, 0.30),
    "bias": level(abs(prod["bias_7d"]) if prod.get("bias_7d") is not None else None, 1.0, 2.0),
    "risk": level(prod.get("risk_7d"), 0.5, 0.7),
    "psi": level(prod.get("psi_7d"), 0.10, 0.25),
    "rej_batch": level(qual.get("batch"), 0.05, 0.10),
    "rej_stream": level(qual.get("stream"), 0.05, 0.10),
    "ge": None if ge_ok is None else (0 if ge_ok >= 1 else 2),
}
print("état", {k: LEVEL[v][1] if v is not None else None for k, v in lv.items()}, "· part biais", share_bias)


dash_id = ok(s.post(f"{BASE}/api/v1/dashboard/", json={"dashboard_title": "ModelWatch — décisions", "slug": "modelwatch",
                                                       "published": True}))["id"]


def M(sql_expr, label):
    return {"expressionType": "SQL", "sqlExpression": sql_expr, "label": label}


def F(sql_expr, clause="WHERE"):
    return {"expressionType": "SQL", "clause": clause, "sqlExpression": sql_expr}


V1F, V2F = F(f"model_version = '{V1_ID}'"), F(f"model_version = '{V2_ID}'")
REG = F("model_version LIKE 'duration_%'")
PROD = F("status = 'production'")          # la version en production est lue, jamais codée en dur


def chart(name, viz, dataset, **params):
    p = {"viz_type": viz, "datasource": f"{ds[dataset]}__table", "time_range": "No filter", "adhoc_filters": [],
         "row_limit": 10000, **params}
    cid = ok(s.post(f"{BASE}/api/v1/chart/", json={"slice_name": name, "viz_type": viz, "description": CHART_TAG,
                                                   "datasource_id": ds[dataset], "datasource_type": "table",
                                                   "params": json.dumps(p), "dashboards": [dash_id]}))["id"]
    print("graphique", cid, name)
    return cid


def formula(name, value, color, style="dashed"):
    return {"name": name, "annotationType": "FORMULA", "sourceType": "", "value": f"{value:.3f}", "show": True,
            "showLabel": True, "style": style, "width": 2, "color": color, "opacity": "", "hideLine": False,
            "overrides": {}, "titleColumn": "", "descriptionColumns": [], "timeColumn": "", "intervalEndColumn": "",
            "showMarkers": False}


EVENTS = {"name": "Événements", "annotationType": "EVENT", "sourceType": "NATIVE", "value": layer_id, "show": True,
          "showLabel": False, "style": "dashed", "width": 1, "color": "#A39B8C", "opacity": "opacityMedium",
          "hideLine": False, "overrides": {"time_range": None}, "titleColumn": "", "descriptionColumns": [],
          "timeColumn": "", "intervalEndColumn": "", "showMarkers": False}

ts = dict(x_axis="day", time_grain_sqla="P1D", show_legend=True, legendOrientation="top", legendType="plain",
          rich_tooltip=True, truncateYAxis=False, x_axis_time_format="%d/%m", tooltipTimeFormat="%d/%m/%Y",
          y_axis_format=".1f", zoomable=False, markerEnabled=False, show_value=False)
tile = dict(header_font_size=0.4, subheader_font_size=0.3)

# ★ RECOMMANDATION ----------------------------------------------------------------------------------
c_reco = chart("Recommandation · 7 derniers jours", "table", "mw_recommandation", query_mode="raw",
               all_columns=["texte"], order_by_cols=[json.dumps(["ord", True])], row_limit=10, include_search=False,
               show_cell_bars=False, allow_rearrange_columns=False, page_length=0)

# 00 · FIABILITÉ DES DONNÉES ---------------------------------------------------------------------------
c_rej_batch = chart("Rejet · historique 2024", "big_number_total", "v_quality_daily",
                    metric=M("100.0 * SUM(n_rejected) / NULLIF(SUM(n_received), 0)", "Rejet"),
                    adhoc_filters=[F("source = 'batch'")], y_axis_format=".2f", **tile,
                    subheader="des trajets reçus mis en quarantaine · repère 5\u00a0%")
c_rej_stream = chart("Rejet · temps réel 2025", "big_number_total", "v_quality_daily",
                     metric=M("100.0 * SUM(n_rejected) / NULLIF(SUM(n_received), 0)", "Rejet"),
                     adhoc_filters=[F("source = 'stream'")], y_axis_format=".2f", **tile,
                     subheader="des trajets reçus mis en quarantaine · repère 5\u00a0%")
c_ge = chart("Great Expectations", "big_number_total", "v_quality_checks",
             metric=M("100.0 * SUM(CASE WHEN success THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0)", "Réussis"),
             y_axis_format=".0f", **tile,
             subheader=f"des {ge_n} attentes respectées sur Silver · une seule en échec bloque le lot")
# Des barres plutôt qu'un entonnoir : longueur exacte, ordre fixe des étapes (même quand deux étapes sont égales).
c_funnel = chart("Temps réel 2025 : du CDC au modèle (trajets par étape)", "echarts_timeseries_bar", "mw_entonnoir",
                 x_axis="etape", metrics=[M("SUM(n)", "Trajets")], orientation="horizontal",
                 x_axis_sort="etape", x_axis_sort_asc=False, show_value=True, y_axis_format=".3s",
                 y_axis_bounds=[0, 1200000],  # place pour les étiquettes de valeur
                 show_legend=False, rich_tooltip=True, truncateYAxis=False, zoomable=False, row_limit=10)
REASON_FR = ("CASE reason WHEN 'montant_negatif' THEN 'Montant négatif' WHEN 'duree_hors_1_180' THEN 'Durée hors 1–180 min' "
             "WHEN 'depart_apres_arrivee' THEN 'Départ après l''arrivée' WHEN 'date_hors_periode' THEN 'Date hors période' "
             "WHEN 'trajet_immobile' THEN 'Trajet immobile (> 60 min)' WHEN 'vitesse_aberrante' THEN 'Vitesse > 80 mph' "
             "WHEN 'colonne_obligatoire_nulle' THEN 'Colonne obligatoire vide' WHEN 'doublon' THEN 'Doublon' "
             "ELSE REPLACE(reason, '_', ' ') END")
c_reasons = chart("Pourquoi les lignes sont rejetées (règle de quarantaine)", "echarts_timeseries_bar", "v_quality_reasons",
                  x_axis={"expressionType": "SQL", "label": "Règle", "sqlExpression": REASON_FR},
                  metrics=[M("SUM(CASE WHEN source = 'batch' THEN n END)", "historique 2024"),
                                            M("SUM(CASE WHEN source = 'stream' THEN n END)", "temps réel 2025")],
                  orientation="horizontal", stack="Stack", show_legend=True, legendOrientation="top",
                  x_axis_sort_series="sum", x_axis_sort_series_ascending=True,  # 2 mesures : tri par total
                  y_axis_format="SMART_NUMBER", rich_tooltip=True, show_value=False, truncateYAxis=False, row_limit=20,
                  zoomable=False)
# ★ SITUATION (sous la recommandation) ---------------------------------------------------------------
c_mae_now = chart("Erreur moyenne", "big_number_total", "mw_situation_7j",
                  metric=M("MAX(mae_7d)", "MAE"), adhoc_filters=[PROD], y_axis_format=".2f", **tile,
                  subheader=f"par trajet · seuil d'alerte {frn(thr_p)}\u00a0min")
c_alert_rate = chart("Heures en alerte", "big_number_total", "mw_situation_7j",
                     metric=M("100.0 * MAX(alert_7d)", "Heures en alerte"), adhoc_filters=[PROD], y_axis_format=".0f",
                     **tile, subheader=f"dont {frn(100 * share_bias, 0) if share_bias is not None else '—'} % "
                                       "à cause du biais · repère 30\u00a0%")
c_bias_now = chart("Biais", "big_number_total", "mw_situation_7j",
                   metric=M("MAX(bias_7d)", "Biais"), adhoc_filters=[PROD], y_axis_format="+.2f", **tile,
                   subheader="prédit − réel ; positif : le modèle surestime · repère ±2\u00a0min")
c_risk = chart("Risque h+1", "big_number_total", "mw_situation_7j",
               metric=M("100.0 * MAX(risk_7d)", "Risque"), adhoc_filters=[PROD], y_axis_format=".0f", **tile,
               subheader="probabilité que l'heure suivante dépasse le seuil · repère 70\u00a0%")

# ① SUSPENDRE ? -------------------------------------------------------------------------------------
ALERT_ERR = M("SUM(CASE WHEN alert AND mae > mae_threshold THEN 1 ELSE 0 END)", "erreur > seuil")
ALERT_BIAS = M("SUM(CASE WHEN alert AND NOT COALESCE(mae > mae_threshold, FALSE) THEN 1 ELSE 0 END)",
               "biais 24 h > 2 min")
c_alert = chart("Heures en alerte par jour et leur cause (production, sur 24 h)", "echarts_timeseries_bar",
                "v_kpi_hourly", metrics=[ALERT_ERR, ALERT_BIAS], adhoc_filters=[PROD], annotation_layers=[EVENTS],
                stack="Stack", y_axis_title="heures en alerte", y_axis_title_margin=30, y_axis_bounds=[0, 24],
                **{**ts, "x_axis": "window_start", "y_axis_format": "d"})

# ② PROMOUVOIR ? ------------------------------------------------------------------------------------
lines = [EVENTS]
if thr.get(V1_ID):
    lines.append(formula(f"Seuil v1 · {frn(thr[V1_ID])} min", thr[V1_ID], V1))
if thr.get(V2_ID):
    lines.append(formula(f"Seuil v2 · {frn(thr[V2_ID])} min", thr[V2_ID], V2))
c_mae = chart("Erreur moyenne par jour : v1 contre v2", "echarts_timeseries_line", "v_kpi_daily",
              metrics=[M(f"MAX(CASE WHEN model_version = '{V1_ID}' THEN mae END)", "v1"),
                       M(f"MAX(CASE WHEN model_version = '{V2_ID}' THEN mae END)", "v2")],
              adhoc_filters=[REG], annotation_layers=lines, y_axis_title="MAE (minutes)", y_axis_title_margin=30,
              y_axis_bounds=[0, None], **ts)
c_ver = chart("Registre MLflow · modèles de durée", "table", "v_model_versions", query_mode="raw",
              all_columns=["model_version", "status", "mae_test", "mae_threshold"],
              adhoc_filters=[F("model_type = 'regression'")], order_by_cols=[json.dumps(["model_version", True])],
              row_limit=50, include_search=False, show_cell_bars=False, allow_rearrange_columns=False,
              column_config={"mae_test": {"d3NumberFormat": ".2f"}, "mae_threshold": {"d3NumberFormat": ".2f"}})
# ③ POURQUOI ? (biais, dérive, risque) ------------------------------------------------------------------
c_bias = chart("Biais par jour (prédit − réel) : le modèle surestime-t-il ?", "echarts_timeseries_line",
               "v_predictions_hourly",
               metrics=[M(f"SUM(CASE WHEN model_version = '{V1_ID}' THEN bias * n_with_actual END) / "
                          f"NULLIF(SUM(CASE WHEN model_version = '{V1_ID}' THEN n_with_actual END), 0)", "v1"),
                        M(f"SUM(CASE WHEN model_version = '{V2_ID}' THEN bias * n_with_actual END) / "
                          f"NULLIF(SUM(CASE WHEN model_version = '{V2_ID}' THEN n_with_actual END), 0)", "v2")],
               adhoc_filters=[REG],
               annotation_layers=[EVENTS, formula("+2 min · surestime", 2, RED), formula("0", 0, "#A39B8C", "solid"),
                                  formula("−2 min · sous-estime", -2, RED)],
               y_axis_title="biais (minutes)", y_axis_title_margin=30, **{**ts, "x_axis": "hour_start"})
c_psi = chart("Dérive des durées (PSI, version en production)", "echarts_timeseries_line", "v_kpi_daily",
              metrics=[M("AVG(psi_moyen)", "PSI moyen du jour")], adhoc_filters=[PROD],
              annotation_layers=[EVENTS, formula("0,10 · à surveiller", 0.10, AMBER),
                                 formula("0,25 · dérive forte", 0.25, RED)],
              y_axis_title="PSI", y_axis_title_margin=30, **{**ts, "y_axis_format": ".2f", "show_legend": False})
sel_bias = lambda per: M(f"SUM(CASE WHEN periode = '{per}' THEN sb END) / "  # noqa: E731
                         f"NULLIF(SUM(CASE WHEN periode = '{per}' THEN nb END), 0)",
                         "avant le 05/01 (04/12 → 04/01)" if per == "avant" else "depuis le 05/01 (05/01 → 28/02)")
c_profile = chart("Biais selon l'heure de départ : avant / depuis le 05/01 (production)",
                  "echarts_timeseries_line", "mw_profil_heure", x_axis="heure",
                  metrics=[sel_bias("avant"), sel_bias("apres")],
                  annotation_layers=[formula("+2 min", 2, RED), formula("0", 0, "#A39B8C", "solid"),
                                     formula("−2 min", -2, RED)],
                  show_legend=True, legendOrientation="top", legendType="plain", rich_tooltip=True, truncateYAxis=False,
                  xAxisForceCategorical=True, x_axis_title="heure de départ (0 h → 23 h)", x_axis_title_margin=30,
                  y_axis_title="biais (minutes)", y_axis_title_margin=45, y_axis_format="+.1f", markerEnabled=True,
                  markerSize=5, zoomable=False, row_limit=100)

# ④ OÙ ? ----------------------------------------------------------------------------------------------
BOROUGHS = F("borough IN ('Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island', 'EWR')")
c_zone = chart("Zones où le modèle se trompe le plus (≥ 1 000 trajets, production)", "table", "v_monitoring_zone",
               query_mode="aggregate", groupby=["zone", "borough"],
               metrics=[M("SUM(mae * n_with_actual) / NULLIF(SUM(n_with_actual), 0)", "MAE (min)"),
                        M("SUM(n_trips)", "Trajets"), M("SUM(CASE WHEN alert THEN 1 ELSE 0 END)", "Heures en alerte")],
               adhoc_filters=[PROD, F("pu_zone_id <> 0"), F("borough <> 'Unknown'"),
                              F("SUM(n_trips) >= 1000", "HAVING")],
               timeseries_limit_metric=M("SUM(mae * n_with_actual) / NULLIF(SUM(n_with_actual), 0)", "MAE (min)"),
               order_desc=True, row_limit=10, include_search=False, show_cell_bars=True, color_pn=False,
               column_config={"MAE (min)": {"d3NumberFormat": ".2f"}, "Trajets": {"d3NumberFormat": ",d"},
                              "Heures en alerte": {"d3NumberFormat": ",d", "showCellBars": False}},
               conditional_formatting=[{"column": "MAE (min)", "operator": ">", "targetValue": thr.get(V1_ID) or 5.98,
                                        "colorScheme": RED}])

# ---------------------------------------------------------------- textes (markdown)
HERO = f"""#### ModelWatch · salle de décision

# Le modèle qui prédit la durée des taxis est-il encore fiable ?

Chaque heure, ModelWatch compare la durée **prédite** par le modèle `duration_gbt` à la durée **réelle** des trajets de New York. La recommandation ci-contre et les 4 chiffres en dessous résument les **7 derniers jours** (jusqu'au {WIN}) ; les chapitres suivants en donnent les preuves.

<p class="mw-hero-notes"><b>05/01/2025</b> péage de congestion de Manhattan &nbsp;·&nbsp; <b>10/02/2025</b> la v2, réentraînée sur janvier, est notée à côté de la v1 &nbsp;·&nbsp; ces dates sont les lignes grises pointillées des graphiques.<br><b>MAE</b> erreur moyenne (min) · <b>biais</b> prédit − réel · <b>seuil</b> MAE de test × 1,3 · <b>PSI</b> écart avec l'entraînement · cellules de moins de 10 trajets masquées (RGPD).<br>Le filtre <b>Période</b> agit sur les courbes et les tables ; la recommandation et les 4 indicateurs portent toujours sur la dernière semaine. Pastille : vert stable, ambre à surveiller, rouge alerte · badge : évolution sur 7 jours, vert si elle va dans le bon sens · jauge : la valeur et son repère (trait).</p>"""

SECTIONS = {
    "s0": ("00 · Fiabilité", "Peut-on faire confiance aux données ?",
           "Avant de juger le modèle, on vérifie la matière première : la part de trajets écartés par les **10 règles** "
           "(quarantaine) et le résultat des **contrôles Great Expectations** sur Silver. Les barres de gauche suivent les "
           "trajets temps réel du CDC jusqu'au modèle : tous les trajets valides sont notés. Seules les règles qui ont rejeté des lignes apparaissent dans les "
           "barres. Un taux de rejet qui s'envole ou des données qui n'arrivent plus faussent tous les chiffres suivants."),
    "s1": ("01 · Suspendre ?", "La version en production tient-elle son seuil ?",
           "Une heure passe **en alerte** si la MAE dépasse le seuil sur au moins 30 trajets, ou si le biais des 24 "
           "dernières heures dépasse 2 minutes. Les barres séparent les deux causes : ici, presque toutes les alertes viennent "
           "du **biais** — la v1 se trompe toujours dans le même sens — alors que sa MAE reste sous le seuil. "
           "Des alertes qui durent plusieurs jours : on suspend ou on remplace."),
    "s2": ("02 · Promouvoir ?", "La nouvelle version se trompe-t-elle moins ?",
           "La v2 est notée **sur les mêmes trajets** que la v1. Si sa courbe reste sous celle de la v1 et sous son "
           "seuil, on déplace l'alias `production` vers la v2 dans MLflow. Le registre rappelle la MAE de test et le seuil "
           "d'alerte de chaque version (seuil = MAE de test × 1,3)."),
    "s3": ("03 · Pourquoi ?", "Pourquoi l'erreur bouge-t-elle ?",
           "Le **biais** dit dans quel sens le modèle se trompe. La v1, entraînée sur octobre – début décembre, passe de "
           "la sous-estimation à la **surestimation** fin décembre, puis nettement en janvier : les trajets raccourcissent "
           "avec la fin des fêtes, et le **péage du 05/01** les raccourcit encore dans Manhattan. Le **profil horaire** "
           "montre où : depuis le 05/01, la v1 surestime de plus de 3 minutes entre 12 h et 17 h. L'écart existe aussi la "
           "nuit, hors des heures payantes : le péage **coïncide** avec la dérive mais n'en est pas la seule cause. Le "
           "**PSI** dit si les durées ne ressemblent plus à celles de l'entraînement."),
    "s4": ("04 · Où ?", "Dans quelles zones le modèle se trompe-t-il ?",
           "Les zones où la production se trompe le plus, parmi celles qui ont au moins 1 000 trajets. En rouge : MAE au-dessus "
           "du seuil. Les aéroports (JFK, LaGuardia) sont les trajets les plus difficiles : c'est là qu'un modèle dédié ou une "
           "variable « aéroport » rapporterait le plus. Zones de moins de 10 trajets par heure masquées (RGPD)."),
}


def section_md(key):
    kicker, title, text = SECTIONS[key]
    return f"#### {kicker}\n\n## {title}\n\n{text}"


# ---------------------------------------------------------------- mise en page
pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
       "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": "ModelWatch — décisions"}},
       "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
layout = [
    [("md:hero", HERO, 7, 57), (c_reco, 5, 57)],
    [(c_mae_now, 3, 34), (c_alert_rate, 3, 34), (c_bias_now, 3, 34), (c_risk, 3, 34)],
    [("md:s0", section_md("s0"), 12, 25)],
    [(c_rej_batch, 4, 30), (c_rej_stream, 4, 30), (c_ge, 4, 30)],
    [(c_funnel, 6, 50), (c_reasons, 6, 50)],
    [("md:s1", section_md("s1"), 12, 23)],
    [(c_alert, 12, 44)],
    [("md:s2", section_md("s2"), 12, 21)],
    [(c_mae, 8, 56), (c_ver, 4, 56)],
    [("md:s3", section_md("s3"), 12, 26)],
    [(c_bias, 12, 52)],
    [(c_profile, 12, 56)],
    [(c_psi, 12, 46)],
    [("md:s4", section_md("s4"), 12, 22)],
    [(c_zone, 12, 50)],
]
for r, row in enumerate(layout):
    rid = f"ROW-{r}"
    pos["GRID_ID"]["children"].append(rid)
    pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    for item in row:
        if isinstance(item[0], str):
            name, code, w, h = item
            cid = f"MARKDOWN-{name.split(':')[1]}"
            pos[cid] = {"type": "MARKDOWN", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                        "meta": {"width": w, "height": h, "code": code}}
        else:
            chart_id, w, h = item
            cid = f"CHART-{chart_id}"
            pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                        "meta": {"chartId": chart_id, "width": w, "height": h}}
        pos[rid]["children"].append(cid)

charts = [c_reco, c_funnel, c_profile, c_rej_batch, c_rej_stream, c_ge, c_reasons, c_mae_now, c_alert_rate,
          c_bias_now, c_risk, c_alert, c_mae, c_ver, c_bias, c_psi, c_zone]


def nf(fid, name, ftype, targets, in_scope, control=None):
    return {"id": fid, "name": name, "filterType": ftype, "targets": targets,
            "defaultDataMask": {"filterState": {}, "extraFormData": {}, "ownState": {}},
            "controlValues": control or {}, "cascadeParentIds": [], "type": "NATIVE_FILTER", "description": "",
            "scope": {"rootPath": ["ROOT_ID"], "excluded": [c for c in charts if c not in in_scope]},
            "chartsInScope": in_scope, "tabsInScope": []}


sel = {"multiSelect": True, "enableEmptyFilter": False, "inverseSelection": False, "searchAllOptions": False,
       "defaultToFirstItem": False}
time_charts = [c_alert, c_mae, c_bias, c_psi, c_zone]
filters = [
    nf("NATIVE_FILTER-periode", "Période", "filter_time", [{}], time_charts),
    nf("NATIVE_FILTER-arrondissement", "Arrondissement", "filter_select",
       [{"datasetId": ds["v_monitoring_zone"], "column": {"name": "borough"}}], [c_zone], sel),
    nf("NATIVE_FILTER-zone", "Zone", "filter_select",
       [{"datasetId": ds["v_monitoring_zone"], "column": {"name": "zone"}}], [c_zone], sel),
]

label_colors = {"v1": V1, "v2": V2, V1_ID: V1, V2_ID: V2, "PSI moyen du jour": AMBER, "production": V1,
                "Trajets": "#8A8273",
                "historique 2024": "#8A8273", "temps réel 2025": TAXI,
                "avant le 05/01 (04/12 → 04/01)": "#A39B8C", "depuis le 05/01 (05/01 → 28/02)": INK,
                "erreur > seuil": RED, "biais 24 h > 2 min": "#DE9D95"}
here = os.path.dirname(os.path.abspath(__file__))
css_path = next((p for p in (os.path.join(here, "modelwatch.css"), "/tmp/modelwatch.css") if os.path.exists(p)), None)
css = open(css_path, encoding="utf-8").read() if css_path else ""
# Cartes d'indicateur : pastille d'état, unité, badge d'évolution et jauge (valeur / seuil), générés ici car
# Superset ne les calcule pas. Tout vient des valeurs lues plus haut ; rien n'est inventé si une valeur manque.
TINT = {0: ("#E6F0E7", "#2F7547"), 1: ("#F7ECD6", "#8E5C0C"), 2: ("#F6E2DF", "#A3372D")}


def evo(now, prev, d=2, unit="", pts=False, better="down"):
    if now is None or prev is None:
        return None
    dv = (now - prev) * (100 if pts else 1)
    good = (abs(now) < abs(prev)) if better == "closer0" else (dv < 0)
    arrow = "▲" if dv > 0 else "▼" if dv < 0 else "="
    return f"{arrow} {frn(abs(dv), d)}{' pt' if pts else unit} en 7 j", good


def frac(x, scale):
    return None if x is None or not scale else max(0.0, min(1.0, x / scale))


mae, bias = prod.get("mae_7d"), prod.get("bias_7d")
KPI = {  # carte : (clé d'état, unité, évolution, part de la jauge, repère sur la jauge)
    c_mae_now: ("mae", " min", evo(mae, prod.get("mae_prev_7d"), unit=" min"),
                frac(mae, 1.5 * thr_p if thr_p else None), 1 / 1.5),
    c_alert_rate: ("alert", " %", evo(prod.get("alert_7d"), prod.get("alert_prev_7d"), 0, pts=True),
                   frac(prod.get("alert_7d"), 1.0), 0.30),
    c_bias_now: ("bias", " min", evo(bias, prod.get("bias_prev_7d"), unit=" min", better="closer0"),
                 frac(abs(bias) if bias is not None else None, 4.0), 0.5),
    c_risk: ("risk", " %", evo(prod.get("risk_7d"), prod.get("risk_prev_7d"), 0, pts=True),
             frac(prod.get("risk_7d"), 1.0), 0.70),
    c_rej_batch: ("rej_batch", " %", None, frac(qual.get("batch"), 0.10), 0.5),
    c_rej_stream: ("rej_stream", " %", None, frac(qual.get("stream"), 0.10), 0.5),
    c_ge: ("ge", " %", None, ge_ok, None),
}
css += "\n/* cartes d'indicateur (générées) */\n"
for cid, (key, unit, ev, val, tick) in KPI.items():
    H = f'.dashboard-component-chart-holder:has([data-test-chart-id="{cid}"])'
    lvl = lv.get(key)
    bg, fg = TINT.get(lvl, ("#EFEBE3", MUTED))
    state_col = LEVEL[lvl][0] if lvl is not None else MUTED
    label = LEVEL[lvl][1] if lvl is not None else "Sans donnée"
    css += (f'{H} {{ --mw-state: {state_col}; --mw-tint: {bg}; --mw-tint-ink: {fg}; }}\n'
            f'{H} .chart-slice::before {{ content: "{label}"; }}\n'
            f'{H} .header-line::after {{ content: "{unit}"; }}\n')
    if ev:
        txt, good = ev
        css += (f'{H} .subheader-line::before {{ content: "{txt}"; '
                f'color: {"#2F7547" if good else "#A3372D"}; background: {"#E6F0E7" if good else "#F6E2DF"}; }}\n')
    if val is not None:
        pct = round(100 * val, 1)
        tick_bg = (f"linear-gradient(90deg, transparent calc({100 * tick:.1f}% - 1px), var(--mw-ink) calc({100 * tick:.1f}% - 1px), "
                   f"var(--mw-ink) calc({100 * tick:.1f}% + 1px), transparent calc({100 * tick:.1f}% + 1px)), ") if tick else ""
        css += (f'{H} .subheader-line::after {{ background: {tick_bg}linear-gradient(90deg, var(--mw-state) {pct}%, '
                f'#ECE6DA {pct}%); }}\n')
css += "\n" + "\n".join(
    f'.dashboard-component-chart-holder:has([data-test-chart-id="{cid}"]) {{ padding: 14px 10px 8px !important; }}'
    for cid in (c_ver, c_zone))
RH = f'.dashboard-component-chart-holder:has([data-test-chart-id="{c_reco}"])'
css += f"""
/* recommandation : table d'une colonne, chaque ligne a son rôle (générée : id du graphique) */
{RH} {{ background: #FBF3E2 !important; border: 1px solid #E8D6AE !important; padding: 24px 26px !important; }}
{RH} .header-title {{ font-family: var(--mw-mono) !important; font-size: 11.5px !important; letter-spacing: .08em;
  text-transform: uppercase; color: #8E5C0C !important; }}
{RH} thead th {{ font-size: 0 !important; padding: 0 !important; height: 0 !important; line-height: 0 !important;
  border: none !important; background: transparent !important; }}
{RH} thead th * {{ display: none !important; }}
/* la table « collante » de Superset reste invisible quand les cellules passent à la ligne : on affiche la table mesurée */
{RH} [role="table"] > div[role="presentation"] {{ visibility: visible !important; }}
{RH} table, {RH} td, {RH} tr {{ background: transparent !important; border: none !important; }}
{RH} table {{ width: 100% !important; table-layout: fixed; }}
{RH} td {{ white-space: normal !important; overflow-wrap: anywhere; padding: 6px 22px 6px 0 !important; font-size: 13.5px; line-height: 1.5;
  color: #3E3A32 !important; }}
{RH} tbody tr:nth-child(1) td {{ font-family: var(--mw-mono); font-size: 11.5px; color: #8E5C0C !important;
  padding-top: 0 !important; }}
{RH} tbody tr:nth-child(2) td {{ font-family: var(--mw-display); font-size: 25px; line-height: 1.15; font-weight: 600;
  color: var(--mw-ink) !important; padding: 4px 22px 10px 0 !important; letter-spacing: -.01em; }}
{RH} tbody tr:nth-child(3) td {{ font-size: 14.5px; color: var(--mw-ink) !important; padding-bottom: 12px !important; }}
{RH} tbody tr:nth-child(4) td, {RH} tbody tr:nth-child(5) td {{ border-top: 1px solid #E8D6AE !important;
  padding: 9px 22px 9px 0 !important; }}
{RH} tbody tr:nth-child(6) td {{ border-top: 1px solid #E8D6AE !important; font-size: 12px; color: var(--mw-muted) !important;
  padding-top: 10px !important; }}
{RH} tbody tr:hover td {{ background: transparent !important; }}
"""
meta = {"native_filter_configuration": filters, "color_scheme": "supersetColors", "refresh_frequency": 0,
        "timed_refresh_immune_slices": [], "expanded_slices": {}, "label_colors": label_colors,
        "shared_label_colors": {}, "color_scheme_domain": [], "cross_filters_enabled": True,
        "filter_bar_orientation": "HORIZONTAL", "chart_configuration": {}, "positions": pos}
ok(s.put(f"{BASE}/api/v1/dashboard/{dash_id}", json={"position_json": json.dumps(pos), "json_metadata": json.dumps(meta),
                                                     "css": css}))
print("dashboard", dash_id, f"{BASE}/superset/dashboard/modelwatch/", "· css", len(css), "car.")

r = s.get(f"{BASE}/api/v1/dashboard/export/?q=!({dash_id})")
if r.status_code == 200:
    open("/tmp/modelwatch_dashboard.zip", "wb").write(r.content)
    print("export OK", len(r.content), "octets")
else:
    print("export ERREUR", r.status_code, r.text[:300]); sys.exit(1)
