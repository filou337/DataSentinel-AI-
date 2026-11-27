import plotly.graph_objects as go
import streamlit as st

from common import time_axis, caption_update, chart, has_data, in_period, label_status, no_data_yet, series_color, sql, style, ts

st.title("Gouvernance")
if not has_data():
    no_data_yet()

kpis = sql("SELECT k.*, MAX(c.checked_at) AS checked_at FROM governance_kpis k JOIN governance_checks c USING (run_id) GROUP BY k.run_id ORDER BY checked_at")
if kpis.empty:
    st.info("Aucun contrôle de gouvernance enregistré. Lancez `make run` (étape governance).")
    st.stop()
last = kpis.iloc[-1]
caption_update(f"Dernier contrôle : {last['run_id']}.")

LABELS = {
    "metadata_coverage": ("Métadonnées", "Part des colonnes réelles documentées dans le catalogue."),
    "classification_coverage": ("Classification", "Part des colonnes réelles ayant une classification."),
    "ownership_coverage": ("Responsables", "Part des assets critiques avec un Data Owner connu."),
    "lineage_coverage": ("Lineage", "Part des assets critiques dont le lineage remonte jusqu'à une source."),
    "governance_compliance": ("Conformité", "Part des contrôles de gouvernance réussis."),
}
for col, (key, (name, help_text)) in zip(st.columns(5), LABELS.items()):
    col.metric(name, f"{last[key]:.0f} %" if last[key] is not None else "—", help=help_text)
st.caption("Le score de gouvernance mesure la présence des dispositifs de gestion, pas la justesse des données : "
           "une table peut être bien gouvernée et contenir des erreurs (voir la page Qualité).")

history = in_period(kpis, "checked_at")
if len(history) > 1:
    st.subheader("Évolution de la conformité")
    fig = go.Figure(go.Scatter(x=ts(history["checked_at"]), y=history["governance_compliance"], mode="lines+markers",
                               line=dict(width=2, color=series_color(0)), marker=dict(size=8),
                               hovertemplate="%{x|%d/%m %H:%M}<br>%{y:.1f} %<extra></extra>"))
    fig.update_yaxes(range=[0, 105])
    chart(time_axis(style(fig, height=220, y_title="%")))

checks = sql("SELECT * FROM governance_checks WHERE run_id = ? ORDER BY status, check_type, asset_id", (last["run_id"],))
failed = checks[checks["status"] == "FAILED"]
st.subheader(f"Écarts à traiter ({len(failed)})")
if failed.empty:
    st.success(f"Les {len(checks)} contrôles sont réussis : catalogue, classification, responsables et lineage sont à jour.")
else:
    st.dataframe(failed[["check_type", "asset_id", "evidence"]].rename(columns={"check_type": "Contrôle", "asset_id": "Asset", "evidence": "Constat"}),
                 hide_index=True, width="stretch")
    st.page_link("pages/08_AI_Investigation.py", label="Faire proposer la documentation par l'agent", icon=":material/troubleshoot:")

with st.expander(f"Tous les contrôles ({len(checks)})"):
    types = st.multiselect("Type de contrôle", sorted(checks["check_type"].unique()), default=sorted(checks["check_type"].unique()))
    view = checks[checks["check_type"].isin(types)]
    st.dataframe(view.assign(Statut=label_status(view["status"]))[["check_type", "asset_id", "Statut", "evidence"]]
                 .rename(columns={"check_type": "Contrôle", "asset_id": "Asset", "evidence": "Constat"}),
                 hide_index=True, width="stretch")
