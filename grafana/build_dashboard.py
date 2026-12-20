"""Genere grafana/dashboards/hydrowatch-realtime.json (monitoring temps reel de la speed layer).

Axe temporel = `processed_at` (horloge reelle de la speed layer) : l'horloge simulee des capteurs peut
etre en avance sur l'horloge murale, Grafana trace donc le moment de traitement.
"""
import json
from pathlib import Path

DS = {"type": "mysql", "uid": "hydro-mysql"}
_id = 0


def nid() -> int:
    global _id
    _id += 1
    return _id


def target(sql: str, fmt: str = "time_series") -> dict:
    return {"refId": "A", "datasource": DS, "format": fmt, "rawQuery": True, "editorMode": "code", "rawSql": sql}


def stat(title, sql, x, y, w=4, h=4, unit="none", thresholds=None, decimals=None):
    steps = thresholds or [{"color": "green", "value": None}]
    d = {"defaults": {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps}}, "overrides": []}
    if decimals is not None:
        d["defaults"]["decimals"] = decimals
    return {
        "id": nid(), "type": "stat", "title": title, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": d, "options": {"colorMode": "background", "graphMode": "none", "reduceOptions": {"calcs": ["lastNotNull"]}},
        "targets": [target(sql, "table")],
    }


def ts(title, sql, x, y, w=12, h=8, unit="none", lines=None):
    custom = {"drawStyle": "line", "lineWidth": 1, "fillOpacity": 6, "showPoints": "never", "spanNulls": True}
    overrides = []
    d = {"defaults": {"unit": unit, "custom": custom}, "overrides": overrides}
    if lines:
        d["defaults"]["thresholds"] = {"mode": "absolute", "steps": [{"color": "transparent", "value": None}] + lines}
        custom["thresholdsStyle"] = {"mode": "line"}
    return {
        "id": nid(), "type": "timeseries", "title": title, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": d,
        "options": {"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull", "max"]}, "tooltip": {"mode": "multi", "sort": "desc"}},
        "targets": [target(sql)],
    }


def table(title, sql, x, y, w=24, h=8):
    return {
        "id": nid(), "type": "table", "title": title, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {
            "defaults": {"custom": {"cellOptions": {"type": "auto"}}},
            "overrides": [
                {
                    "matcher": {"id": "byName", "options": "alert_level"},
                    "properties": [
                        {"id": "mappings", "value": [{"type": "value", "options": {
                            "CRITICAL": {"color": "red", "text": "CRITICAL"},
                            "WARNING": {"color": "orange", "text": "WARNING"}}}]},
                        {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                    ],
                }
            ],
        },
        "options": {"showHeader": True},
        "targets": [target(sql, "table")],
    }


panels = [
    stat("Zones en alerte (2 min)", "SELECT COUNT(DISTINCT zone_id) AS zones FROM rt_zone_metrics WHERE alert_level <> 'OK' AND processed_at > NOW() - INTERVAL 2 MINUTE",
         0, 0, thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}, {"color": "red", "value": 3}]),
    stat("Alertes CRITICAL (2 min)", "SELECT COUNT(*) AS critical FROM rt_zone_metrics WHERE alert_level = 'CRITICAL' AND processed_at > NOW() - INTERVAL 2 MINUTE",
         4, 0, thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 1}]),
    stat("Messages ingeres (5 min)", "SELECT COALESCE(SUM(rows_ingested),0) AS messages FROM rt_pipeline_stats WHERE batch_ts > NOW() - INTERVAL 5 MINUTE",
         8, 0, thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}]),
    stat("Latence moyenne Kafka->Bronze", "SELECT COALESCE(AVG(avg_latency_ms),0) AS latency FROM rt_pipeline_stats WHERE batch_ts > NOW() - INTERVAL 5 MINUTE",
         12, 0, unit="ms", decimals=0, thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 5000}, {"color": "red", "value": 15000}]),
    stat("Zones surveillees", "SELECT COUNT(DISTINCT zone_id) AS zones FROM rt_zone_metrics WHERE processed_at > NOW() - INTERVAL 2 MINUTE",
         16, 0),
    stat("Eau non facturee moyenne (NRW %)", "SELECT ROUND(AVG(nrw_pct),1) AS nrw FROM rt_zone_metrics WHERE processed_at > NOW() - INTERVAL 5 MINUTE AND nrw_pct IS NOT NULL",
         20, 0, unit="percent", thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 25}, {"color": "red", "value": 35}]),
    ts("Pression moyenne par zone (bar)",
       "SELECT processed_at AS time, zone_id AS metric, pressure_avg_bar AS value FROM rt_zone_metrics WHERE $__timeFilter(processed_at) AND zone_id IN ($zone) ORDER BY processed_at",
       0, 4, unit="pressurebar"),
    ts("Debit d'entree par zone (m3/h)",
       "SELECT processed_at AS time, zone_id AS metric, flow_in_m3h AS value FROM rt_zone_metrics WHERE $__timeFilter(processed_at) AND zone_id IN ($zone) ORDER BY processed_at",
       12, 4),
    ts("Surplus de debit non explique (part du debit moyen) - seuils 7 % / 15 %",
       "SELECT processed_at AS time, zone_id AS metric, excess_ratio AS value FROM rt_zone_metrics WHERE $__timeFilter(processed_at) AND zone_id IN ($zone) AND excess_ratio IS NOT NULL ORDER BY processed_at",
       0, 12, unit="percentunit",
       lines=[{"color": "orange", "value": 0.07}, {"color": "red", "value": 0.15}]),
    ts("Pression minimale par zone (bar) - seuils 1,5 / 1,0",
       "SELECT processed_at AS time, zone_id AS metric, pressure_min_bar AS value FROM rt_zone_metrics WHERE $__timeFilter(processed_at) AND zone_id IN ($zone) ORDER BY processed_at",
       12, 12, unit="pressurebar", lines=[{"color": "red", "value": 1.0}, {"color": "orange", "value": 1.5}]),
    table("Alertes recentes",
          "SELECT processed_at, zone_id, alert_level, alert_type, ROUND(excess_ratio,3) AS excess_ratio, ROUND(excess_flow_m3h,1) AS excess_m3h, ROUND(pressure_min_bar,2) AS pressure_min_bar, window_start AS sim_window FROM rt_zone_metrics WHERE alert_level <> 'OK' ORDER BY processed_at DESC LIMIT 25",
          0, 20),
    ts("Debit du pipeline : messages / micro-batch",
       "SELECT batch_ts AS time, rows_ingested AS messages FROM rt_pipeline_stats WHERE $__timeFilter(batch_ts) ORDER BY batch_ts",
       0, 28),
    ts("Latence Kafka -> Bronze (ms)",
       "SELECT batch_ts AS time, avg_latency_ms AS moyenne, max_latency_ms AS maximum FROM rt_pipeline_stats WHERE $__timeFilter(batch_ts) ORDER BY batch_ts",
       12, 28, unit="ms"),
]

dashboard = {
    "uid": "hydrowatch-realtime",
    "title": "HydroWatch - Monitoring temps reel",
    "tags": ["hydrowatch", "speed-layer"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "refresh": "10s",
    "time": {"from": "now-30m", "to": "now"},
    "templating": {
        "list": [
            {
                "name": "zone", "label": "Zone", "type": "query", "datasource": DS,
                "query": "SELECT zone_id FROM zones ORDER BY zone_id", "definition": "SELECT zone_id FROM zones ORDER BY zone_id",
                "multi": True, "includeAll": True, "current": {"selected": True, "text": "All", "value": "$__all"},
                "refresh": 1, "sort": 1,
            }
        ]
    },
    "panels": panels,
}

out = Path(__file__).parent / "dashboards" / "hydrowatch-realtime.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(dashboard, indent=2), encoding="utf-8")
print(f"ecrit : {out} ({len(panels)} panneaux)")
