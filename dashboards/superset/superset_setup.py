"""Crée le dashboard Superset « ModelWatch — décisions » (T2.8) par l'API REST, puis l'exporte.
Lancé dans le conteneur superset : python /tmp/superset_setup.py
Idempotent : supprime d'abord le dashboard et les graphiques « MW · » existants."""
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


# ---------- nettoyage (idempotence)
for d in all_items("dashboard"):
    if d.get("slug") == "modelwatch":
        ok(s.delete(f"{BASE}/api/v1/dashboard/{d['id']}"))
for c in all_items("chart"):
    if c["slice_name"].startswith("MW · "):
        ok(s.delete(f"{BASE}/api/v1/chart/{c['id']}"))

# ---------- base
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

# ---------- datasets
existing = {(d["schema"], d["table_name"]): d["id"] for d in all_items("dataset")}
ds = {}
for t in ("v_kpi_daily", "v_monitoring_zone", "v_alerts", "v_model_versions"):
    if ("serving", t) in existing:
        ds[t] = existing[("serving", t)]
        ok(s.put(f"{BASE}/api/v1/dataset/{ds[t]}/refresh"))
    else:
        ds[t] = ok(s.post(f"{BASE}/api/v1/dataset/", json={"database": db_id, "schema": "serving", "table_name": t}))["id"]
print("datasets", ds)

dash_id = ok(s.post(f"{BASE}/api/v1/dashboard/", json={"dashboard_title": "ModelWatch — décisions", "slug": "modelwatch",
                                                       "published": True}))["id"]


def M(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def F(sql):
    return {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": sql}


V1 = F("model_version = 'duration_gbt-v1'")


def chart(name, viz, dataset, **params):
    p = {"viz_type": viz, "datasource": f"{ds[dataset]}__table", "time_range": "No filter", "adhoc_filters": [],
         "row_limit": 10000, **params}
    cid = ok(s.post(f"{BASE}/api/v1/chart/", json={"slice_name": f"MW · {name}", "viz_type": viz,
                                                   "datasource_id": ds[dataset], "datasource_type": "table",
                                                   "params": json.dumps(p), "dashboards": [dash_id]}))["id"]
    print("graphique", cid, name)
    return cid


ts = dict(x_axis="day", time_grain_sqla="P1D", show_legend=True, rich_tooltip=True, truncateYAxis=False)
c_mae = chart("MAE par version et par jour (promouvoir)", "echarts_timeseries_line", "v_kpi_daily",
              metrics=[M("AVG(mae)", "MAE (min)")], groupby=["model_version"],
              adhoc_filters=[F("model_version LIKE 'duration_%'")], y_axis_title="minutes", **ts)
c_seuil = chart("MAE de v1 vs seuil métier (suspendre)", "echarts_timeseries_line", "v_kpi_daily",
                metrics=[M("AVG(mae)", "MAE v1"), M("MAX(mae_threshold)", "Seuil (MAE test × 1,3)")],
                adhoc_filters=[V1], **ts)
c_psi = chart("Dérive des données — PSI (examiner)", "echarts_timeseries_line", "v_kpi_daily",
              metrics=[M("AVG(psi_moyen)", "PSI moyen"), M("MAX(psi_max)", "PSI max")], adhoc_filters=[V1], **ts)
c_risk = chart("Risque de dégradation — modèle 2 (réentraîner)", "big_number", "v_kpi_daily",
               metric=M("AVG(risque_moyen)", "Risque moyen"), adhoc_filters=[V1], x_axis="day", time_grain_sqla="P1D",
               compare_lag=7, compare_suffix="vs 7 j", y_axis_format=".2f", show_trend_line=True, start_y_axis_at_zero=True)
c_alert = chart("Heures en alerte par jour (suspendre)", "echarts_timeseries_bar", "v_kpi_daily",
                metrics=[M("SUM(heures_en_alerte)", "Heures en alerte")], groupby=["model_version"],
                adhoc_filters=[F("model_version LIKE 'duration_%'")], **ts)
c_zone = chart("MAE par zone (où le modèle se trompe)", "table", "v_monitoring_zone", query_mode="aggregate",
               groupby=["zone", "borough"], metrics=[M("AVG(mae)", "MAE moyenne"), M("AVG(psi)", "PSI moyen"),
                                                    M("SUM(n_trips)", "Trajets"),
                                                    M("SUM(CASE WHEN alert THEN 1 ELSE 0 END)", "Heures en alerte")],
               adhoc_filters=[V1, F("pu_zone_id <> 0")], timeseries_limit_metric=M("AVG(mae)", "MAE moyenne"),
               order_desc=True, row_limit=25)
c_todo = chart("Zones à examiner (alertes)", "table", "v_alerts", query_mode="raw",
               all_columns=["window_start", "zone", "borough", "model_version", "n_trips", "mae", "mae_threshold", "psi",
                            "risk_score"], order_by_cols=[json.dumps(["window_start", False])], row_limit=500)
c_ver = chart("Versions du modèle", "table", "v_model_versions", query_mode="raw",
              all_columns=["model_version", "model_type", "status", "trained_at", "train_period", "mae_test", "rmse_test",
                           "mae_threshold", "f1_test", "pr_auc_test"], row_limit=50)

# ---------- mise en page
md = ("### ModelWatch — du KPI à la décision\n"
      "**Promouvoir** une version si sa MAE est sous celle de la production · **Examiner le trafic** si le PSI > 0,1 · "
      "**Planifier un réentraînement** si le risque (modèle 2) > 0,7 · **Suspendre le modèle** si l'alerte dure.\n\n"
      "_Péage de congestion de Manhattan le 05/01/2025. Cellules < 10 trajets masquées (RGPD)._")
pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
       "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": "ModelWatch — décisions"}},
       "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
layout = [[("md", 12, 22)], [(c_risk, 3, 50), (c_alert, 5, 50), (c_seuil, 4, 50)], [(c_mae, 6, 55), (c_psi, 6, 55)],
          [(c_zone, 6, 70), (c_todo, 6, 70)], [(c_ver, 12, 40)]]
for r, row in enumerate(layout):
    rid = f"ROW-{r}"
    pos["GRID_ID"]["children"].append(rid)
    pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    for item, w, h in row:
        if item == "md":
            cid = "MARKDOWN-intro"
            pos[cid] = {"type": "MARKDOWN", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                        "meta": {"width": w, "height": h, "code": md}}
        else:
            cid = f"CHART-{item}"
            pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                        "meta": {"chartId": item, "width": w, "height": h}}
        pos[rid]["children"].append(cid)

charts = [c_mae, c_seuil, c_psi, c_risk, c_alert, c_zone, c_todo, c_ver]
kpi_charts = [c_mae, c_seuil, c_psi, c_risk, c_alert]


def nf(fid, name, ftype, targets, in_scope, control=None):
    return {"id": fid, "name": name, "filterType": ftype, "targets": targets,
            "defaultDataMask": {"filterState": {}, "extraFormData": {}, "ownState": {}},
            "controlValues": control or {}, "cascadeParentIds": [], "type": "NATIVE_FILTER", "description": "",
            "scope": {"rootPath": ["ROOT_ID"], "excluded": [c for c in charts if c not in in_scope]},
            "chartsInScope": in_scope, "tabsInScope": []}


sel = {"multiSelect": True, "enableEmptyFilter": False, "inverseSelection": False, "searchAllOptions": False,
       "defaultToFirstItem": False}
filters = [
    nf("NATIVE_FILTER-periode", "Période", "filter_time", [{}], charts),
    nf("NATIVE_FILTER-version", "Version", "filter_select",
       [{"datasetId": ds["v_kpi_daily"], "column": {"name": "model_version"}}], [c_mae, c_alert, c_todo], sel),
    nf("NATIVE_FILTER-zone", "Zone", "filter_select",
       [{"datasetId": ds["v_monitoring_zone"], "column": {"name": "zone"}}], [c_zone, c_todo], sel),
    nf("NATIVE_FILTER-arrondissement", "Arrondissement", "filter_select",
       [{"datasetId": ds["v_monitoring_zone"], "column": {"name": "borough"}}], [c_zone, c_todo], sel),
]
meta = {"native_filter_configuration": filters, "color_scheme": "supersetColors", "refresh_frequency": 0,
        "timed_refresh_immune_slices": [], "expanded_slices": {}, "label_colors": {}, "cross_filters_enabled": True,
        "chart_configuration": {}, "positions": pos}
ok(s.put(f"{BASE}/api/v1/dashboard/{dash_id}", json={"position_json": json.dumps(pos), "json_metadata": json.dumps(meta)}))
print("dashboard", dash_id, f"{BASE}/superset/dashboard/modelwatch/")

r = s.get(f"{BASE}/api/v1/dashboard/export/?q=!({dash_id})")
if r.status_code == 200:
    open("/tmp/modelwatch_dashboard.zip", "wb").write(r.content)
    print("export OK", len(r.content), "octets")
else:
    print("export ERREUR", r.status_code, r.text[:300]); sys.exit(1)
