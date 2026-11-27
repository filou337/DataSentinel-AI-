import plotly.graph_objects as go
import streamlit as st

from common import (
    STATUS_COLORS, caption_update, chart, filters, has_data, in_period, keep_pipeline, label_severity, label_status,
    local_time, no_data_yet, paths, refresh, sql, style, time_axis, ts,
)
from src.incidents import store
from src.monitoring.metrics import compute_ops_metrics

st.title("Supervision DataOps")
if not has_data():
    no_data_yet()
f = filters()
caption_update(f"Runs et incidents sur : {f['period_label'].lower()}.")

m = compute_ops_metrics(paths().tracking_db)
runs = in_period(sql("SELECT * FROM pipeline_runs WHERE status != 'RUNNING' ORDER BY start_time DESC"), "start_time")
runs = runs[runs["pipeline_name"].map(keep_pipeline) & runs["environment"].isin(f["environments"])]

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Runs", len(runs))
c2.metric("Runs réussis", f"{100 * runs['status'].isin(['SUCCESS', 'WARNING']).mean():.0f} %" if len(runs) else "—",
          help="Un run en avertissement (règles qualité en échec) compte comme réussi : le traitement a abouti.")
c3.metric("MTTD", f"{m['mttd_minutes']} min" if m["mttd_minutes"] is not None else "—",
          help="Délai moyen entre la première tentative en échec et l'ouverture de l'incident.")
c4.metric("MTTR", f"{m['mttr_hours']} h" if m["mttr_hours"] is not None else "—",
          help="Délai moyen entre l'ouverture d'un incident et sa résolution vérifiée.")
backlog = sum(b["count"] for b in m["incident_backlog"].values())
c5.metric("Incidents non clôturés", backlog, help="Ouverts, pris en charge, ou résolus mais pas encore documentés.")

# ---- historique des runs ----
st.subheader("Historique des runs")
if runs.empty:
    st.info("Aucun run sur la période sélectionnée.")
else:
    runs = runs.assign(duration=(ts(runs["end_time"]) - ts(runs["start_time"])).dt.total_seconds().round(1), start=ts(runs["start_time"]))
    fig = go.Figure()
    # Le point coloré sert d'icône ; le libellé de légende porte le statut (jamais la couleur seule).
    for status, color, name in [("SUCCESS", STATUS_COLORS["good"], "Réussi"), ("WARNING", STATUS_COLORS["warning"], "Avertissement"),
                                ("FAILED", STATUS_COLORS["critical"], "Échec")]:
        part = runs[runs["status"] == status]
        if part.empty:
            continue
        fig.add_scatter(x=part["start"], y=part["duration"], mode="markers", name=name,
                        marker=dict(size=10, color=color, line=dict(width=2, color="rgba(255,255,255,0.9)")),
                        customdata=part[["pipeline_name", "run_id", "error_code"]].fillna(""),
                        hovertemplate="%{customdata[0]}<br>%{x|%d/%m %H:%M:%S}<br>%{y} s<br>%{customdata[2]}<extra></extra>")
    chart(time_axis(style(fig, height=260, y_title="durée (s)")))

    pipelines = sorted(runs["pipeline_name"].unique())
    chosen = st.multiselect("Pipeline", pipelines, default=pipelines)
    table = runs[runs["pipeline_name"].isin(chosen)]
    table = table.assign(Statut=label_status(table["status"]), Début=table["start"].dt.tz_convert("Europe/Paris").dt.strftime("%d/%m %H:%M:%S"),
                         error_code=table["error_code"].fillna(""))
    event = st.dataframe(
        table[["run_id", "pipeline_name", "Début", "Statut", "duration", "rows_read", "rows_written", "retry_count", "error_code"]]
        .rename(columns={"pipeline_name": "Pipeline", "duration": "Durée (s)", "rows_read": "Lues", "rows_written": "Écrites",
                         "retry_count": "Relance", "error_code": "Erreur"}),
        hide_index=True, width="stretch", on_select="rerun", selection_mode="single-row", key="runs_table",
    )
    selected = event.selection.rows
    if selected:
        run_id = table.iloc[selected[0]]["run_id"]
        logs = sql("SELECT timestamp, level, error_code, message FROM pipeline_logs WHERE run_id = ? ORDER BY log_id", (run_id,))
        logs = logs.assign(timestamp=local_time(logs["timestamp"]), error_code=logs["error_code"].fillna(""))
        st.markdown(f"**Logs de {run_id}**")
        st.dataframe(logs, hide_index=True, width="stretch")
    else:
        st.caption("Sélectionnez un run pour afficher ses logs.")

# ---- incidents ----
st.subheader("Incidents")
incidents = in_period(sql("SELECT * FROM incidents ORDER BY incident_id DESC"), "opened_at")
incidents = incidents[incidents["severity"].isin(f["severities"])] if not incidents.empty else incidents
show_closed = st.toggle("Inclure les incidents clôturés", value=False)
if not show_closed and not incidents.empty:
    incidents = incidents[incidents["status"] != "CLOSED"]
if incidents.empty:
    st.success("Aucun incident pour ces filtres.")
    st.stop()

incidents = incidents.assign(Incident=incidents["incident_id"].map(store.label))
st.dataframe(incidents.assign(Statut=label_status(incidents["status"]), Sévérité=label_severity(incidents["severity"]))
             [["Incident", "Statut", "Sévérité", "category", "occurrence_count", "pipeline_name", "summary"]]
             .rename(columns={"category": "Catégorie", "occurrence_count": "Occurrences", "pipeline_name": "Pipeline", "summary": "Résumé"}),
             hide_index=True, width="stretch")

ref = st.selectbox("Détail de l'incident", incidents["Incident"])
inc = incidents[incidents["Incident"] == ref].iloc[0]
st.markdown(f"**{ref}** {label_status(incidents.loc[incidents['Incident'] == ref, 'status']).iloc[0]}, "
            f"{label_severity(incidents.loc[incidents['Incident'] == ref, 'severity']).iloc[0]}, catégorie {inc['category']}.  \n{inc['summary']}")
if inc["root_cause"]:
    st.markdown(f"Cause racine : {inc['root_cause']}")
events = sql("SELECT timestamp, event_type, actor, message FROM incident_events WHERE incident_id = ? ORDER BY event_id", (int(inc["incident_id"]),))
events = events.assign(timestamp=local_time(events["timestamp"]))
st.dataframe(events.rename(columns={"timestamp": "Horodatage", "event_type": "Événement", "actor": "Acteur", "message": "Message"}),
             hide_index=True, width="stretch")

# ---- actions opérateur (écritures tracées dans incident_events) ----
db = store.db(paths().tracking_db)
if inc["status"] == "OPEN":
    with st.form(f"ack_{ref}"):
        st.markdown("**Prendre en charge**")
        who = st.text_input("Votre nom")
        note = st.text_input("Note (facultative)")
        if st.form_submit_button("Prendre en charge"):
            if not who.strip():
                st.error("Indiquez votre nom : chaque action est tracée.")
            else:
                store.acknowledge(db, ref, who.strip(), note)
                refresh()
                st.rerun()
if inc["status"] != "CLOSED":
    st.markdown("**Relancer** : la reprise exécute Spark, elle se lance depuis un terminal.")
    st.code(f".venv/bin/python -m src.pipeline rerun {ref} --by <votre nom>", language="bash")
    with st.form(f"close_{ref}"):
        st.markdown("**Clôturer**" + ("" if inc["status"] == "RESOLVED" else " (l'incident n'est pas encore vérifié par un run sain)"))
        who = st.text_input("Votre nom", key=f"close_who_{ref}")
        cause = st.text_area("Cause racine (obligatoire)")
        resolution = st.text_input("Résolution")
        if st.form_submit_button("Clôturer l'incident"):
            try:
                if not who.strip():
                    raise store.IncidentError("Indiquez votre nom : chaque action est tracée.")
                store.close(db, ref, who.strip(), cause, resolution)
                refresh()
                st.rerun()
            except store.IncidentError as e:
                st.error(str(e))
