"""Génère dashboards/grafana/dashboards/modelwatch_realtime.json — design « tour de contrôle ».

    python3 dashboards/grafana/build_dashboard.py dashboards/grafana/dashboards/modelwatch_realtime.json

Grafana relit le fichier toutes les 30 s (provisioning), sans redémarrage."""
import json, sys

OUT = sys.argv[1]
DS = {"type": "grafana-postgresql-datasource", "uid": "modelwatch-serving"}
V1, V2 = "#8A8FFF", "#2DD4BF"
RED, AMBER, GREEN, TAXI, INK2, MUTED = "#F2545B", "#F5B841", "#3CCB7F", "#FFC629", "#E6E8EC", "#9AA1AE"
VER = "model_version = '${version}'"
panels, pid = [], [0]


def nid():
    pid[0] += 1
    return pid[0]


def q(sql, ref="A", fmt="table"):
    return {"refId": ref, "datasource": DS, "editorMode": "code", "format": fmt, "rawQuery": True, "rawSql": sql}


def steps(*pairs):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in pairs]}


def add(p, x, y, w, h):
    p.update({"id": nid(), "gridPos": {"x": x, "y": y, "w": w, "h": h}, "datasource": DS})
    panels.append(p)
    return p


def row(title, y):
    panels.append({"id": nid(), "type": "row", "title": title, "collapsed": False, "panels": [],
                   "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}})


def stat(title, sql, desc, unit="none", thresholds=None, color_mode="value", mappings=None, decimals=None,
         graph="none", text_mode="value", fixed=None, value_size=30):
    defaults = {"unit": unit, "mappings": mappings or [], "thresholds": thresholds or steps((None, INK2)),
                "color": {"mode": "fixed", "fixedColor": fixed} if fixed else {"mode": "thresholds"}}
    if decimals is not None:
        defaults["decimals"] = decimals
    return {"type": "stat", "title": title, "description": desc, "targets": [q(sql)],
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^(?!time$).*$/", "values": False},
                        "colorMode": color_mode, "graphMode": graph, "justifyMode": "center", "textMode": text_mode,
                        "wideLayout": True, "showPercentChange": False, "orientation": "auto",
                        "text": {"valueSize": value_size, "titleSize": 13}}}


def gauge(title, sql, desc, unit, mx, thresholds, decimals=0):
    return {"type": "gauge", "title": title, "description": desc, "targets": [q(sql)],
            "fieldConfig": {"defaults": {"unit": unit, "min": 0, "max": mx, "decimals": decimals,
                                         "thresholds": thresholds, "color": {"mode": "thresholds"}}, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "showThresholdMarkers": True, "showThresholdLabels": False, "minVizWidth": 75,
                        "minVizHeight": 75, "sizing": "auto", "text": {"valueSize": 30}}}


def ts(title, targets, desc, unit, overrides=(), thresholds=None, th_style="off", fill=12, draw="line",
       gradient="opacity", soft_max=None, soft_min=None, legend=True):
    custom = {"drawStyle": draw, "lineInterpolation": "smooth", "lineWidth": 2, "fillOpacity": fill,
              "gradientMode": gradient, "showPoints": "never", "spanNulls": 3600000,
              "axisBorderShow": False, "axisColorMode": "text", "axisPlacement": "auto",
              "thresholdsStyle": {"mode": th_style}, "barAlignment": 0, "barWidthFactor": 0.8}
    if soft_max is not None:
        custom["axisSoftMax"] = soft_max
    if soft_min is not None:
        custom["axisSoftMin"] = soft_min
    return {"type": "timeseries", "title": title, "description": desc, "targets": targets,
            "fieldConfig": {"defaults": {"unit": unit, "custom": custom,
                                         "thresholds": thresholds or steps((None, "transparent")),
                                         "color": {"mode": "fixed", "fixedColor": INK2}},
                            "overrides": list(overrides)},
            "options": {"legend": {"showLegend": legend, "displayMode": "list", "placement": "bottom"},
                        "tooltip": {"mode": "multi", "sort": "none"}}}


def color_by_name(name, color, extra=()):
    props = [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}, *extra]
    return {"matcher": {"id": "byName", "options": name}, "properties": props}


def color_by_regex(rx, color, extra=()):
    props = [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}, *extra]
    return {"matcher": {"id": "byRegexp", "options": rx}, "properties": props}


DASHED = [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [8, 6]}},
          {"id": "custom.fillOpacity", "value": 0}, {"id": "custom.lineWidth", "value": 2}]
VERSION_COLORS = [color_by_regex(".*duration_gbt-v1.*", V1), color_by_regex(".*duration_gbt-v2.*", V2)]

# ------------------------------------------------------------------ en-tête
HEADER = f"""
<div style="display:flex;align-items:flex-end;justify-content:space-between;gap:24px;flex-wrap:wrap;padding:6px 4px 0">
  <div>
    <div style="font:600 11px/1 'IBM Plex Mono',ui-monospace,monospace;letter-spacing:.16em;text-transform:uppercase;color:{TAXI}">
      <span style="display:inline-block;width:9px;height:9px;background:{TAXI};border-radius:2px;margin-right:9px"></span>ModelWatch · tour de contrôle</div>
    <div style="font:500 28px/1.15 'Space Grotesk','Inter',sans-serif;letter-spacing:-.02em;color:#fff;margin-top:10px">
      Le modèle de durée, heure par heure</div>
    <div style="font:400 13.5px/1.5 'Inter',sans-serif;color:{MUTED};margin-top:6px;max-width:760px">
      Chaque heure, l'erreur du modèle sur les trajets terminés est comparée à son seuil. Vert : tout va bien. Ambre : à surveiller. Rouge : une décision s'impose.</div>
  </div>
  <div style="display:flex;gap:18px;font:500 12px/1 'Inter',sans-serif;color:{MUTED};padding-bottom:4px">
    <span><i style="display:inline-block;width:14px;height:3px;background:{V1};vertical-align:middle;margin-right:6px"></i>v1</span>
    <span><i style="display:inline-block;width:14px;height:3px;background:{V2};vertical-align:middle;margin-right:6px"></i>v2</span>
    <span><i style="display:inline-block;width:14px;border-top:2px dashed {RED};vertical-align:middle;margin-right:6px"></i>seuil</span>
    <span><i style="display:inline-block;width:9px;height:9px;border-radius:50%;background:{GREEN};margin-right:5px"></i>OK</span>
    <span><i style="display:inline-block;width:9px;height:9px;border-radius:50%;background:{AMBER};margin-right:5px"></i>surveiller</span>
    <span><i style="display:inline-block;width:9px;height:9px;border-radius:50%;background:{RED};margin-right:5px"></i>alerte</span>
  </div>
</div>"""
add({"type": "text", "title": "", "transparent": True,
     "options": {"mode": "html", "content": HEADER, "code": {"language": "plaintext", "showLineNumbers": False}}},
    0, 0, 24, 4)

# ------------------------------------------------------------------ ① maintenant
row("①  Maintenant — dernière heure de la période", 4)
y = 5
add(stat("État",
         f"SELECT window_start AS time, CASE WHEN alert_int = 0 THEN 'STABLE' WHEN mae > mae_threshold "
         f"THEN 'ALERTE · erreur' ELSE 'ALERTE · biais' END AS \"État\" FROM serving.v_kpi_hourly "
         f"WHERE $__timeFilter(window_start) AND {VER} ORDER BY 1 DESC LIMIT 1",
         "Règle D-06 sur la dernière heure. « erreur » : MAE > seuil (≥ 30 trajets). « biais » : |biais 24 h| > 2 min, le modèle se trompe toujours dans le même sens.",
         thresholds=steps((None, GREEN), (1, RED)), color_mode="background",
         mappings=[{"type": "value", "options": {"STABLE": {"color": GREEN, "index": 0},
                                                 "ALERTE · erreur": {"color": RED, "index": 1},
                                                 "ALERTE · biais": {"color": RED, "index": 2}}}],
         value_size=20),
    0, y, 3, 6)
add(gauge("Erreur/seuil",
          f"SELECT window_start AS time, 100 * mae / NULLIF(mae_threshold, 0) AS \"Erreur / seuil\" "
          f"FROM serving.v_kpi_hourly WHERE $__timeFilter(window_start) AND {VER} AND mae IS NOT NULL "
          f"ORDER BY 1 DESC LIMIT 1",
          "MAE de la dernière heure en % du seuil métier (MAE de test × 1,3). Au-delà de 100 % : heure en alerte.",
          "percent", 150, steps((None, GREEN), (80, AMBER), (100, RED))),
    3, y, 3, 6)
add(stat("Biais 24 h",
         f"WITH m AS (SELECT MAX(minute_start) AS t FROM serving.v_predictions_minute "
         f"WHERE $__timeFilter(minute_start) AND {VER}) "
         f"SELECT m.t AS time, SUM(p.bias * p.n_with_actual) / NULLIF(SUM(CASE WHEN p.bias IS NOT NULL "
         f"THEN p.n_with_actual END), 0) AS \"Biais 24 h\" FROM serving.v_predictions_minute p, m "
         f"WHERE p.minute_start > m.t - INTERVAL '24 hours' AND p.minute_start <= m.t AND p.{VER} GROUP BY m.t",
         "Prédit − réel, moyenne des 24 dernières heures. > 0 : le modèle surestime la durée ; < 0 : il la sous-estime. "
         "Au-delà de ±2 min, l'heure passe en alerte même si la MAE reste sous le seuil.",
         unit="m", decimals=2,
         thresholds=steps((None, RED), (-2, AMBER), (-1, GREEN), (1, AMBER), (2, RED))),
    6, y, 3, 6)
add(gauge("Risque h+1",
          f"SELECT window_start AS time, risk_score AS \"Risque\" FROM serving.v_kpi_hourly "
          f"WHERE $__timeFilter(window_start) AND {VER} AND risk_score IS NOT NULL ORDER BY 1 DESC LIMIT 1",
          "Probabilité (modèle 2) que la MAE dépasse le seuil l'heure suivante. Au-delà de 70 % : planifier un réentraînement.",
          "percentunit", 1, steps((None, GREEN), (0.5, AMBER), (0.7, RED))),
    9, y, 3, 6)
add(stat("Dérive PSI",
         f"SELECT window_start AS time, psi AS \"PSI\" FROM serving.v_kpi_hourly "
         f"WHERE $__timeFilter(window_start) AND {VER} ORDER BY 1",
         "Dérive des durées de trajet : écart (PSI) entre les durées observées et celles de l'entraînement. < 0,10 stable · 0,10–0,25 à surveiller · > 0,25 dérive forte.",
         thresholds=steps((None, GREEN), (0.1, AMBER), (0.25, RED)), decimals=2),
    12, y, 3, 6)
add(stat("En alerte",
         f"SELECT now() AS time, 1.0 * SUM(alert_int) / NULLIF(COUNT(*), 0) AS \"Heures en alerte\" "
         f"FROM serving.v_kpi_hourly WHERE $__timeFilter(window_start) AND {VER}",
         "Part des heures de la période en alerte (règle D-06 : MAE > seuil ou |biais 24 h| > 2 min).", unit="percentunit", decimals=0,
         thresholds=steps((None, GREEN), (0.1, AMBER), (0.3, RED))),
    15, y, 3, 6)
add(stat("Fraîcheur",
         "SELECT TO_CHAR(last_pickup_ts, 'DD/MM HH24:MI') AS \"Dernier trajet\" FROM serving.v_freshness "
         "WHERE source = 'stream'",
         "Dernier trajet reçu : heure de départ du trajet le plus récent arrivé en Silver par le temps réel (CDC Debezium → Kafka). "
         "Si elle n'avance plus pendant la démo, la chaîne d'ingestion est arrêtée.",
         text_mode="value", color_mode="value", fixed=INK2, value_size=22),
    18, y, 3, 6)
add(stat("Quarantaine",
         "SELECT MAX(day)::timestamp AS time, 1.0 * SUM(n_rejected) / NULLIF(SUM(n_received), 0) AS \"Rejet\" "
         "FROM serving.v_quality_daily WHERE source = 'stream' AND $__timeFilter(day)",
         "Rejetés en quarantaine : part des trajets temps réel écartés par les 10 règles qualité (montant négatif, durée hors 1–180 min…) "
         "sur la période. Habituel : environ 3 %. Au-delà de 5 % : à surveiller ; de 10 % : les chiffres du modèle deviennent douteux.",
         unit="percentunit", decimals=1, thresholds=steps((None, GREEN), (0.05, AMBER), (0.10, RED))),
    21, y, 3, 6)

# ------------------------------------------------------------------ ② santé
row("②  Santé du modèle — faut-il suspendre ?", 11)
y = 12
add(ts("Erreur moyenne (MAE) par heure, comparée au seuil",
       [q(f"SELECT window_start AS time, mae AS \"MAE · ${{version}}\", mae_threshold AS \"Seuil\" "
          f"FROM serving.v_kpi_hourly WHERE $__timeFilter(window_start) AND {VER} ORDER BY 1", fmt="time_series"),
        q("SELECT minute_start AS time, SUM(COALESCE(mae,0)*n_with_actual) OVER w / NULLIF(SUM(CASE WHEN mae IS NOT NULL "
          "THEN n_with_actual ELSE 0 END) OVER w, 0) AS \"Glissante 60 min\" FROM serving.v_predictions_minute "
          f"WHERE $__timeFilter(minute_start) AND {VER} WINDOW w AS (ORDER BY minute_start RANGE BETWEEN "
          "INTERVAL '59 minutes' PRECEDING AND CURRENT ROW) ORDER BY 1", ref="B", fmt="time_series")],
       "Toutes zones. Au-dessus de la ligne rouge pointillée (MAE de test × 1,3), l'heure peut passer en alerte.",
       "m", overrides=[*VERSION_COLORS,
                       color_by_name("Seuil", RED, DASHED),
                       color_by_name("Glissante 60 min", "#5B6070", [{"id": "custom.fillOpacity", "value": 0},
                                                                    {"id": "custom.lineWidth", "value": 1}])],
       soft_min=0),
    0, y, 16, 9)
add(ts("Biais glissant sur 24 h (prédit − réel)",
       [q("SELECT minute_start AS time, SUM(COALESCE(bias,0)*n_with_actual) OVER w24 / NULLIF(SUM(CASE WHEN bias IS NOT NULL "
          "THEN n_with_actual ELSE 0 END) OVER w24, 0) AS \"Biais 24 h\" FROM serving.v_predictions_minute "
          f"WHERE $__timeFilter(minute_start) AND {VER} WINDOW w24 AS (ORDER BY minute_start RANGE BETWEEN "
          "INTERVAL '1439 minutes' PRECEDING AND CURRENT ROW) ORDER BY 1", fmt="time_series")],
       "Au-dessus de 0 : le modèle surestime la durée ; en dessous : il sous-estime. Hors de la bande ±2 min : alerte.",
       "m", thresholds=steps((None, "rgba(242,84,91,.16)"), (-2, "rgba(60,203,127,.10)"), (2, "rgba(242,84,91,.16)")),
       th_style="line+area", fill=0, gradient="none", overrides=[color_by_name("Biais 24 h", TAXI)], legend=False),
    16, y, 8, 9)

# ------------------------------------------------------------------ ③ dérive et activité
row("③  Dérive des données — faut-il examiner ?", 21)
y = 22
add(ts("Dérive des durées : PSI horaire (toutes zones)",
       [q(f"SELECT window_start AS time, psi AS \"PSI\" FROM serving.v_kpi_hourly "
          f"WHERE $__timeFilter(window_start) AND {VER} ORDER BY 1", fmt="time_series")],
       "Bandes : vert < 0,10 (stable), ambre 0,10–0,25 (à surveiller), rouge > 0,25 (dérive forte).",
       "none", thresholds=steps((None, "rgba(60,203,127,.10)"), (0.1, "rgba(245,184,65,.14)"), (0.25, "rgba(242,84,91,.16)")),
       th_style="area", fill=0, gradient="none", overrides=[color_by_name("PSI", "#E6E8EC")], legend=False),
    0, y, 16, 8)
add(ts("Débit : trajets par minute",
       [q(f"SELECT minute_start AS time, n_trips AS \"Trajets / min\" FROM serving.v_predictions_minute "
          f"WHERE $__timeFilter(minute_start) AND {VER} ORDER BY 1", fmt="time_series")],
       "Trajets notés par minute de départ. En janvier–février, le flux temps réel ne contient que 15 % des trajets "
       "(échantillon du rejeu).", "short", fill=35, gradient="opacity",
       overrides=[color_by_name("Trajets / min", "#8E97A8")], legend=False),
    16, y, 8, 8)

# ------------------------------------------------------------------ ④ anticiper
row("④  Anticiper — faut-il réentraîner ?", 30)
y = 31
add(ts("Risque de dégradation l'heure suivante (modèle 2)",
       [q(f"SELECT window_start AS time, risk_score AS \"Risque\" FROM serving.v_kpi_hourly "
          f"WHERE $__timeFilter(window_start) AND {VER} ORDER BY 1", fmt="time_series")],
       "Probabilité que la MAE dépasse le seuil l'heure suivante. Ligne rouge : 70 %, seuil de réentraînement.",
       "percentunit", thresholds=steps((None, "transparent"), (0.7, "rgba(242,84,91,.9)")), th_style="dashed",
       fill=25, gradient="scheme", overrides=[{"matcher": {"id": "byName", "options": "Risque"}, "properties": [
           {"id": "color", "value": {"mode": "continuous-GrYlRd"}}, {"id": "min", "value": 0},
           {"id": "max", "value": 1}]}], legend=False),
    0, y, 12, 8)
add({"type": "state-timeline", "title": "Alerte heure par heure",
     "description": "Chaque bande est une heure. Rouge : l'heure est en alerte (règle D-06).",
     "targets": [q(f"SELECT window_start AS time, alert_int AS \"${{version}}\" FROM serving.v_kpi_hourly "
                   f"WHERE $__timeFilter(window_start) AND {VER} ORDER BY 1", fmt="time_series")],
     "fieldConfig": {"defaults": {"color": {"mode": "thresholds"}, "thresholds": steps((None, GREEN), (1, RED)),
                                  "mappings": [{"type": "value", "options": {
                                      "0": {"text": "OK", "color": GREEN, "index": 0},
                                      "1": {"text": "Alerte", "color": RED, "index": 1}}}],
                                  "custom": {"fillOpacity": 85, "lineWidth": 0}}, "overrides": []},
     "options": {"showValue": "never", "rowHeight": 0.8, "mergeValues": True, "alignValue": "left",
                 "legend": {"showLegend": False, "displayMode": "list", "placement": "bottom"},
                 "tooltip": {"mode": "single", "sort": "none"}}},
    12, y, 12, 8)

# ------------------------------------------------------------------ ⑤ où agir
row("⑤  Où agir — zones en alerte", 39)
y = 40
add({"type": "table", "title": "Zones en alerte (≥ 10 trajets), les plus récentes d'abord",
     "description": "Erreur / seuil : 100 % = le seuil. Risque : probabilité de dégradation l'heure suivante (modèle 2).",
     "targets": [q("SELECT window_start AS \"Heure\", zone AS \"Zone\", borough AS \"Arrondissement\", "
                   "n_trips AS \"Trajets\", mae AS \"MAE\", 100 * mae / NULLIF(mae_threshold, 0) AS \"Erreur / seuil\", "
                   "psi AS \"PSI\", risk_score AS \"Risque\" FROM serving.v_alerts "
                   f"WHERE $__timeFilter(window_start) AND {VER} ORDER BY window_start DESC, mae DESC LIMIT 200")],
     "fieldConfig": {"defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}, "inspect": False},
                                  "thresholds": steps((None, INK2)), "color": {"mode": "thresholds"}},
                     "overrides": [
                         {"matcher": {"id": "byName", "options": "Heure"},
                          "properties": [{"id": "unit", "value": "time:DD/MM/YYYY HH:mm"},
                                         {"id": "custom.width", "value": 150}]},
                         {"matcher": {"id": "byName", "options": "MAE"},
                          "properties": [{"id": "unit", "value": "m"}, {"id": "decimals", "value": 2}]},
                         {"matcher": {"id": "byName", "options": "Trajets"},
                          "properties": [{"id": "custom.width", "value": 90}]},
                         {"matcher": {"id": "byName", "options": "Erreur / seuil"},
                          "properties": [{"id": "unit", "value": "percent"}, {"id": "decimals", "value": 0},
                                         {"id": "min", "value": 0}, {"id": "max", "value": 200},
                                         {"id": "thresholds", "value": steps((None, GREEN), (80, AMBER), (100, RED))},
                                         {"id": "custom.cellOptions",
                                          "value": {"type": "gauge", "mode": "basic", "valueDisplayMode": "text"}}]},
                         {"matcher": {"id": "byName", "options": "PSI"},
                          "properties": [{"id": "decimals", "value": 2},
                                         {"id": "thresholds", "value": steps((None, GREEN), (0.1, AMBER), (0.25, RED))},
                                         {"id": "custom.cellOptions", "value": {"type": "color-text"}}]},
                         {"matcher": {"id": "byName", "options": "Risque"},
                          "properties": [{"id": "unit", "value": "percentunit"}, {"id": "decimals", "value": 0},
                                         {"id": "min", "value": 0}, {"id": "max", "value": 1},
                                         {"id": "thresholds", "value": steps((None, GREEN), (0.5, AMBER), (0.7, RED))},
                                         {"id": "custom.cellOptions",
                                          "value": {"type": "gauge", "mode": "lcd", "valueDisplayMode": "text"}}]}]},
     "options": {"showHeader": True, "cellHeight": "sm", "footer": {"show": False, "reducer": ["sum"]},
                 "sortBy": []}},
    0, y, 24, 10)

dash = {
    "uid": "modelwatch-realtime", "title": "ModelWatch — tour de contrôle (temps réel)", "tags": ["modelwatch"],
    "timezone": "utc", "editable": True, "refresh": "10s", "schemaVersion": 39, "version": 2,
    "graphTooltip": 1, "style": "dark", "liveNow": False, "fiscalYearStartMonth": 0,
    "description": "Heures en heure locale de New York (stockées sans fuseau, affichées telles quelles : fuseau du dashboard = UTC).",
    "time": {"from": "2024-12-28T00:00:00.000Z", "to": "2025-01-20T00:00:00.000Z"},
    "timepicker": {"refresh_intervals": ["10s", "30s", "1m", "5m"]},
    "templating": {"list": [{"name": "version", "label": "Version du modèle", "type": "query", "datasource": DS,
                             "query": "SELECT model_version FROM serving.v_model_versions WHERE model_type = 'regression' "
                                      "ORDER BY (status = 'production') DESC, model_version",
                             "definition": "SELECT model_version FROM serving.v_model_versions WHERE model_type = 'regression'",
                             "refresh": 1, "current": {"text": "duration_gbt-v1", "value": "duration_gbt-v1"},
                             "includeAll": False, "multi": False}]},
    "annotations": {"list": [{"builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True,
                              "hide": True, "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts",
                              "type": "dashboard"},
                             {"name": "Repères", "enable": True, "iconColor": TAXI, "datasource": DS,
                              "target": {"rawQuery": True, "format": "table", "editorMode": "code", "refId": "Anno",
                                         "rawSql": "SELECT * FROM (VALUES (TIMESTAMP '2025-01-05 00:00', 'Péage de congestion de Manhattan'), "
                                                   "(TIMESTAMP '2025-02-10 00:00', 'v2 notée en parallèle de v1')) AS e(time, text) "
                                                   "WHERE $__timeFilter(time)"}}]},
    "panels": panels,
}
json.dump(dash, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("ok", len(panels), "panneaux")
