"""HydroWatch - dashboard metier (restitution) : reseau, cube NRW, fuites ML, demande ML, temps reel, gouvernance."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st
from deltalake import DeltaTable

DATA = Path(os.environ.get("DATA_DIR", "/data"))
GOLD = DATA / "lakehouse" / "gold"
SILVER = DATA / "lakehouse" / "silver"
REPORTS = DATA / "reports"

st.set_page_config(page_title="HydroWatch", page_icon="💧", layout="wide")


# ----------------------------------------------------------------------------- acces donnees
@st.cache_data(ttl=60, show_spinner=False)
def delta(path: str) -> pd.DataFrame | None:
    try:
        return DeltaTable(path).to_pandas()
    except Exception:
        return None


def report(name: str) -> dict | list | None:
    p = REPORTS / name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None


def mysql_df(sql: str) -> pd.DataFrame | None:
    try:
        import pymysql

        conn = pymysql.connect(
            host=os.environ.get("MYSQL_HOST", "mysql"),
            user=os.environ.get("MYSQL_RO_USER", "grafana_ro"),
            password=os.environ.get("MYSQL_RO_PASSWORD", "grafana_ro_pw"),
            database="hydro",
            connect_timeout=3,
        )
        try:
            return pd.read_sql(sql, conn)
        finally:
            conn.close()
    except Exception:
        return None


def need(df, what: str) -> bool:
    if df is None or len(df) == 0:
        st.info(f"{what} indisponible : lancer le pipeline (DAG Airflow `hydrowatch_lambda_medallion`).")
        return True
    return False


zones = delta(str(SILVER / "dim_zones"))
cube = delta(str(GOLD / "cube_nrw"))
zone_hourly = delta(str(GOLD / "zone_hourly"))
leak_scores = delta(str(GOLD / "leak_scores"))
forecast = delta(str(GOLD / "demand_forecast"))
leaks = delta(str(SILVER / "leak_events"))

st.title("💧 HydroWatch")
st.caption("Surveillance des reseaux hydrauliques - detection de fuites et prevision de la demande en eau")

tabs = st.tabs(["Reseau & NRW", "Fuites (ML)", "Demande (ML)", "Temps reel", "Qualite & gouvernance"])

# ----------------------------------------------------------------------------- 1. reseau & NRW
with tabs[0]:
    if need(cube, "Cube NRW") or need(zones, "Referentiel zones"):
        pass
    else:
        total = cube[cube["grouping_level"] == 7].iloc[0]
        by_zone = cube[cube["grouping_level"] == 5].merge(zones[["zone_id", "zone_name", "latitude", "longitude", "n_connections"]], on="zone_id")
        by_district = cube[cube["grouping_level"] == 3][["district", "volume_in_m3", "volume_billed_m3", "nrw_pct", "pressure_avg_bar", "leak_hours"]]
        by_day = cube[cube["grouping_level"] == 6].sort_values("day")

        c = st.columns(5)
        c[0].metric("Zones surveillees", len(by_zone))
        c[1].metric("Volume injecte", f"{total.volume_in_m3:,.0f} m3")
        c[2].metric("Eau non facturee (NRW)", f"{total.nrw_pct:.1f} %")
        c[3].metric("Pression moyenne", f"{total.pressure_avg_bar:.2f} bar")
        n_open = int((leaks["status"] == "OPEN").sum()) if leaks is not None else 0
        c[4].metric("Fuites ouvertes", n_open)

        left, right = st.columns([3, 2])
        with left:
            st.subheader("Carte des zones - eau non facturee")
            q1, q2 = by_zone["nrw_pct"].quantile([0.5, 0.85])
            by_zone["color"] = by_zone["nrw_pct"].apply(lambda v: "#d62728" if v >= q2 else ("#ff9f1c" if v >= q1 else "#2ca02c"))
            by_zone["size"] = by_zone["n_connections"] * 0.15
            st.map(by_zone, latitude="latitude", longitude="longitude", size="size", color="color")
            st.caption("Rouge : 15 % des zones les plus perdantes - orange : au-dessus de la mediane - vert : sous la mediane.")
        with right:
            st.subheader("Par quartier")
            st.dataframe(
                by_district.rename(columns={"volume_in_m3": "inject (m3)", "volume_billed_m3": "facture (m3)", "pressure_avg_bar": "pression (bar)"})
                .sort_values("nrw_pct", ascending=False),
                hide_index=True,
                use_container_width=True,
            )

        st.subheader("NRW par zone (CUBE Spark SQL)")
        st.bar_chart(by_zone.sort_values("nrw_pct", ascending=False).set_index("zone_id")["nrw_pct"])
        st.subheader("Evolution journaliere (tout le reseau)")
        st.line_chart(by_day.set_index("day")[["nrw_pct"]])
        with st.expander("Heures de fuite active par zone (verite terrain des interventions)"):
            st.bar_chart(by_zone.set_index("zone_id")["leak_hours"])

# ----------------------------------------------------------------------------- 2. fuites ML
with tabs[1]:
    m = report("leak_metrics.json")
    if need(leak_scores, "Scores de fuite") or m is None:
        pass
    else:
        t = m["test"]
        st.markdown(f"**Modele retenu : `{m['best_model']}`** - evaluation sur un test temporel (jamais vu a l'entrainement)")
        c = st.columns(5)
        c[0].metric("PR-AUC", f"{t['auc_pr']:.3f}")
        c[1].metric("ROC-AUC", f"{t['auc_roc']:.3f}")
        c[2].metric("Precision", f"{t['precision']:.3f}")
        c[3].metric("Rappel", f"{t['recall']:.3f}")
        c[4].metric("F1", f"{t['f1']:.3f}")
        st.caption(
            f"Matrice de confusion (test) : {t['tp']} fuites detectees, {t['fn']} manquees, {t['fp']} fausses alertes, {t['tn']} heures normales. "
            "Donnees simulees : les scores sont plus favorables que sur un reseau reel."
        )

        l, r = st.columns(2)
        with l:
            st.subheader("Zones a risque (24 dernieres heures)")
            last = leak_scores["hour_ts"].max()
            recent = leak_scores[leak_scores["hour_ts"] > last - pd.Timedelta(hours=24)]
            risk = recent.groupby("zone_id").agg(proba_moyenne=("prob_leak", "mean"), proba_max=("prob_leak", "max")).sort_values("proba_moyenne", ascending=False)
            st.dataframe(risk.style.format("{:.2f}").background_gradient(cmap="Reds", subset=["proba_moyenne"]), use_container_width=True)
        with r:
            st.subheader("Variables les plus influentes")
            imp = pd.Series(m["feature_importance"]).head(12).sort_values()
            st.bar_chart(imp, horizontal=True)

        st.subheader("Probabilite de fuite vs fuites declarees")
        zsel = st.selectbox("Zone", sorted(leak_scores["zone_id"].unique()), key="leak_zone")
        z = leak_scores[leak_scores["zone_id"] == zsel].sort_values("hour_ts").set_index("hour_ts")
        st.line_chart(z[["prob_leak"]].join(z["label_leak"].astype(float).rename("fuite declaree")))

        with st.expander("Comparaison des modeles (validation)"):
            st.dataframe(pd.DataFrame(m["validation"]).T[["auc_pr", "auc_roc", "precision", "recall", "f1"]].style.format("{:.3f}"))

# ----------------------------------------------------------------------------- 3. demande ML
with tabs[2]:
    d = report("demand_metrics.json")
    if need(forecast, "Previsions de demande") or d is None:
        pass
    else:
        t, b = d["test"], d["baseline_persistence_test"]
        st.markdown(f"**Modele retenu : `{d['best_model']}`** - prevision de la demande a H+1 par zone")
        c = st.columns(4)
        c[0].metric("MAE (test)", f"{t['mae_m3h']:.2f} m3/h", delta=f"{t['mae_m3h'] - b['mae_m3h']:.2f} vs persistance", delta_color="inverse")
        c[1].metric("RMSE (test)", f"{t['rmse_m3h']:.2f} m3/h")
        c[2].metric("MAPE (test)", f"{t['mape_pct']:.1f} %")
        c[3].metric("R2 (test)", f"{t['r2']:.3f}")

        st.subheader("Previsions H+1 - prochaine heure, toutes les zones")
        nxt = forecast[forecast["split"] == "forecast"][["zone_id", "forecast_for_ts", "y_pred_m3h"]].sort_values("zone_id")
        st.dataframe(nxt.rename(columns={"forecast_for_ts": "heure prevue", "y_pred_m3h": "demande prevue (m3/h)"}).style.format({"demande prevue (m3/h)": "{:.1f}"}), hide_index=True)

        zsel = st.selectbox("Zone", sorted(forecast["zone_id"].unique()), key="dem_zone")
        z = forecast[(forecast["zone_id"] == zsel) & (forecast["split"].isin(["test", "forecast"]))].sort_values("forecast_for_ts").set_index("forecast_for_ts")
        st.line_chart(z[["y_true_m3h", "y_pred_m3h"]].rename(columns={"y_true_m3h": "reel", "y_pred_m3h": "prevu"}))

# ----------------------------------------------------------------------------- 4. temps reel
with tabs[3]:

    @st.fragment(run_every=10)
    def realtime() -> None:
        rt = mysql_df(
            "SELECT zone_id, window_start, processed_at, flow_in_m3h, billed_m3h, excess_ratio, nrw_pct, pressure_avg_bar, "
            "pressure_min_bar, alert_level, alert_type FROM rt_zone_metrics WHERE processed_at > NOW() - INTERVAL 10 MINUTE"
        )
        if rt is None or rt.empty:
            st.info("Aucune donnee temps reel : `docker compose --profile live up -d`.")
            return
        latest = rt.sort_values("window_start").groupby("zone_id").tail(1).sort_values("zone_id")
        n_alert = int((latest["alert_level"] != "OK").sum())
        c = st.columns(3)
        c[0].metric("Zones surveillees", len(latest))
        c[1].metric("Zones en alerte", n_alert)
        c[2].metric("Derniere fenetre simulee", str(latest["window_start"].max())[:16])
        st.dataframe(
            latest.assign(excess_ratio=latest["excess_ratio"].round(3), flow_in_m3h=latest["flow_in_m3h"].round(1),
                          pressure_avg_bar=latest["pressure_avg_bar"].round(2), pressure_min_bar=latest["pressure_min_bar"].round(2))
            .drop(columns=["billed_m3h", "nrw_pct", "processed_at"])
            .style.map(lambda v: "background-color:#ffcccc" if v == "CRITICAL" else ("background-color:#ffe8b3" if v == "WARNING" else ""), subset=["alert_level"]),
            hide_index=True,
            use_container_width=True,
        )
        st.caption("Rafraichi toutes les 10 s - source : speed layer Kafka -> Spark Structured Streaming -> MySQL. Monitoring detaille : Grafana.")

    realtime()

# ----------------------------------------------------------------------------- 5. qualite & gouvernance
with tabs[4]:
    q = report("silver_quality.json")
    ge = report("ge_validation.json")
    cat = report("catalogue.json")
    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Qualite - couche Silver")
        if q:
            st.metric("Mesures Silver", f"{q['silver_rows']:,}")
            st.write(f"Bronze total : **{q['bronze_total']:,}** (batch {q['bronze_batch_rows']:,} + stream {q['bronze_stream_rows']:,})")
            st.write(f"Doublons supprimes : **{q['duplicates_removed']:,}** - Rejets en quarantaine : **{q['quarantine_rows']:,}**")
            st.bar_chart(pd.Series(q["quarantine_by_reason"]))
            st.caption(f"Origine des lignes Silver : {q['silver_rows_by_source']}")
        else:
            st.info("Rapport qualite absent.")
    with c2:
        st.subheader("Great Expectations - porte d'entree Silver")
        if ge:
            st.metric("Controles reussis", f"{ge['passed']}/{ge['total']}")
            st.dataframe(pd.DataFrame(ge["results"])[["table", "expectation", "success", "detail"]], hide_index=True, use_container_width=True, height=300)
        else:
            st.info("Validation absente.")
    st.subheader("Catalogue de metadonnees")
    if cat:
        df = pd.DataFrame(cat)[["table", "layer", "rows", "size_mb", "pii", "retention", "refresh", "description"]]
        st.dataframe(df, hide_index=True, use_container_width=True)
    else:
        st.info("Catalogue absent : tache `build_metadata_catalogue` du DAG.")
