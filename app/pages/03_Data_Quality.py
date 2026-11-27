import json

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from common import (
    time_axis,
    caption_update, chart, delta, filters, has_data, in_period, label_severity, label_status, mask_personal,
    no_data_yet, series_color, sql, style, ts,
)
from src.quality.score import compute_scores

st.title("Qualité des données")
if not has_data():
    no_data_yet()
f = filters()

results = sql("SELECT * FROM quality_results")
if results.empty:
    st.info("Aucun contrôle qualité enregistré. Lancez `make run` (étape quality).")
    st.stop()
latest_run = results.loc[results["result_id"].idxmax(), "run_id"]
latest = results[results["run_id"] == latest_run]
caption_update(f"Dernier contrôle : {latest_run}.")

# ---- scores (toutes règles du dernier contrôle, sans filtre : c'est le score officiel) ----
s = compute_scores(latest.to_dict("records"))
c1, c2, c3, c4 = st.columns(4)
c1.metric("Score pondéré", s["weighted_score"], help="Conformité des lignes pondérée par la sévérité (LOW=1 … CRITICAL=4).")
c2.metric("Conformité des lignes", f"{s['row_conformity']} %", help="Moyenne, par règle, de la part de lignes conformes.")
c3.metric("Règles réussies", f"{s['rules_pass_rate']} %", help=f"{s['rules_evaluated']} règles évaluées, {s['rules_in_error']} non évaluables.")
rejected = int(latest.loc[(latest["blocking"] == 1) & (latest["status"] == "FAILED"), "affected_rows"].sum())
c4.metric("Lignes en quarantaine", rejected, help="Échecs de règles bloquantes : ces lignes sont exclues de Gold.")
st.caption("Les trois scores lisent le même contrôle différemment : une règle qui échoue sur 1 ligne pèse autant qu'une "
           "règle qui échoue sur toutes dans « règles réussies », pas dans les deux autres.")

# ---- évolution ----
history = in_period(results, "executed_at")
by_run = [(grp["executed_at"].max(), compute_scores(grp.to_dict("records"))["weighted_score"]) for _, grp in history.groupby("run_id")]
if len(by_run) > 1:
    st.subheader("Évolution du score pondéré")
    evo = pd.DataFrame(by_run, columns=["executed_at", "score"]).sort_values("executed_at")
    fig = go.Figure(go.Scatter(x=ts(evo["executed_at"]), y=evo["score"], mode="lines+markers", line=dict(width=2, color=series_color(0)),
                               marker=dict(size=8), hovertemplate="%{x|%d/%m %H:%M}<br>score %{y:.1f}<extra></extra>"))
    chart(time_axis(style(fig, height=240, y_title="score")))

# ---- résultats par règle (filtres globaux) ----
view = latest[latest["dataset"].isin(f["datasets"]) & latest["severity"].isin(f["severities"])].copy()
dims = st.multiselect("Dimension", sorted(latest["dimension"].unique()), default=sorted(latest["dimension"].unique()))
view = view[view["dimension"].isin(dims)]
st.subheader(f"Résultats par règle ({len(view)})")
if view.empty:
    st.info("Aucune règle ne correspond aux filtres.")
    st.stop()

failed = view[view["status"] == "FAILED"].sort_values("affected_rows")
if not failed.empty:
    fig = go.Figure()
    for slot, (blocking, name) in enumerate([(1, "Bloquante (quarantaine)"), (0, "Non bloquante")]):
        part = failed[failed["blocking"] == blocking]
        fig.add_bar(y=part["rule_id"], x=part["affected_rows"], orientation="h", name=name, marker_color=series_color(slot),
                    customdata=part[["rows_checked", "dataset"]], hovertemplate="%{y}<br>%{x} / %{customdata[0]} lignes (%{customdata[1]})<extra></extra>")
    fig.update_layout(barmode="stack")
    longest = int(failed["rule_id"].str.len().max())
    chart(style(fig, height=max(220, 26 * len(failed)), x_title="lignes en échec", left=8 * longest + 16))

table = view.assign(
    Statut=label_status(view["status"]), Sévérité=label_severity(view["severity"]),
    Bloquante=view["blocking"].map({1: "oui", 0: "non"}),
    **{"Taux d'échec (%)": (100 * view["affected_rows"] / view["rows_checked"].where(view["rows_checked"] > 0)).round(2)},
)[["rule_id", "dataset", "column_name", "dimension", "Sévérité", "Bloquante", "Statut", "affected_rows", "rows_checked", "Taux d'échec (%)", "details"]]
table.columns = ["Règle", "Jeu", "Colonne", "Dimension", "Sévérité", "Bloquante", "Statut", "En échec", "Contrôlées", "Taux d'échec (%)", "Détail"]
st.dataframe(table, hide_index=True, width="stretch")

# ---- détail d'une règle ----
st.subheader("Détail d'une règle")
rule_id = st.selectbox("Règle", view.sort_values(["status", "affected_rows"], ascending=[True, False])["rule_id"])
rule = sql("SELECT * FROM quality_rules WHERE rule_id = ?", (rule_id,))
res = view[view["rule_id"] == rule_id].iloc[0]
if not rule.empty:
    r = rule.iloc[0]
    st.markdown(f"**{r['description']}**  \nVersion {r['rule_version']}, responsable `{r['owner_role']}`, "
                f"contrôle `{json.loads(r['check_json'])['type']}`.")
samples = json.loads(res["sample_keys"])
if samples:
    st.markdown("Exemples de clés en échec : " + ", ".join(f"`{k}`" for k in samples))

trend = results[results["rule_id"] == rule_id].sort_values("result_id")
if len(trend) > 1:
    fig = go.Figure(go.Scatter(x=ts(trend["executed_at"]), y=trend["affected_rows"], mode="lines+markers",
                               line=dict(width=2, color=series_color(0)), marker=dict(size=8),
                               hovertemplate="%{x|%d/%m %H:%M}<br>%{y} lignes en échec<extra></extra>"))
    chart(time_axis(style(fig, height=200, y_title="lignes en échec")))

if res["blocking"] == 1:
    quarantine = delta("quarantine", res["dataset"])
    if quarantine is None:
        st.info("Pas de table de quarantaine pour ce jeu.")
    else:
        rows = quarantine[quarantine["rule_id"] == rule_id]
        st.markdown(f"**Lignes en quarantaine pour cette règle : {len(rows)}**")
        technical = {"record_hash", "bronze_run_id", "silver_run_id", "silver_updated_at", "transformation_version", "source_system", "ingestion_timestamp"}
        shown = rows[[c for c in rows.columns if c not in technical]]
        st.dataframe(mask_personal(shown, f"quarantine.{res['dataset']}", key=f"pii_{rule_id}"), hide_index=True, width="stretch")
