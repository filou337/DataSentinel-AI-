"""Investigation IA : faits mesurés, hypothèses et actions sont visuellement distincts (cahier, section 9)."""

import pandas as pd
import streamlit as st

from common import SEVERITY, STATUS, has_data, no_data_yet, paths, refresh, sql
from src.agents.report import decide, get_report
from src.incidents import store

st.title("Investigation IA")
if not has_data():
    no_data_yet()
st.caption("L'agent consulte la plateforme en lecture seule et propose ; il n'agit pas. Mode hors ligne (règles explicites, sans LLM).")

st.markdown("""
<style>
.ds-fact, .ds-hyp, .ds-act { padding: .6rem .8rem; margin: 0 0 .5rem 0; border-radius: 6px; line-height: 1.45; }
.ds-fact { border-left: 4px solid #424340; background: rgba(66,67,64,.05); }
.ds-hyp  { border: 2px dashed #606C5A; background: rgba(184,203,208,.28); }
.ds-act  { border: 1px solid #B0B9A8; background: rgba(255,255,255,.55); }
.ds-meta { font-size: .82rem; opacity: .75; margin-top: .25rem; }
.ds-tag  { font-size: .78rem; font-weight: 600; padding: .05rem .45rem; border-radius: 4px; border: 1px solid currentColor; margin-right: .35rem; white-space: nowrap; display: inline-block; }
</style>
""", unsafe_allow_html=True)

db_path = paths().tracking_db
incidents = sql("SELECT * FROM incidents ORDER BY CASE WHEN status IN ('OPEN', 'ACKNOWLEDGED') THEN 0 ELSE 1 END, incident_id DESC")
if incidents.empty:
    st.success("Aucun incident : rien à investiguer.")
    st.stop()

labels = [f"{store.label(r['incident_id'])}  {STATUS[r['status']]}  {r['summary'][:70]}" for _, r in incidents.iterrows()]
choice = st.selectbox("Incident", range(len(labels)), format_func=lambda i: labels[i])
inc = incidents.iloc[choice]
iid = int(inc["incident_id"])

reports = sql("SELECT report_id, approval_status, created_at FROM agent_reports WHERE incident_id = ? ORDER BY report_id DESC", (iid,))
c1, c2 = st.columns([1, 3])
if c1.button("Lancer l'investigation", type="primary"):
    from src.agents.graph import investigate

    with st.spinner("L'agent consulte les runs, les contrôles et le lineage…"):
        state = investigate(db_path, iid)
    refresh()
    st.session_state[f"report_{iid}"] = state["report_id"]
    st.rerun()
c2.caption(f"{len(reports)} rapport(s) pour cet incident." if not reports.empty else "Aucun rapport pour cet incident.")

if reports.empty:
    st.stop()
report_ids = reports["report_id"].tolist()
default = st.session_state.get(f"report_{iid}", report_ids[0])
rid = st.selectbox("Rapport", report_ids, index=report_ids.index(default) if default in report_ids else 0,
                   format_func=lambda r: f"R-{r:04d}  {STATUS[reports.loc[reports['report_id'] == r, 'approval_status'].iloc[0]]}")
r = get_report(db_path, rid)

st.markdown(f"#### R-{rid:04d} : {r['incident_type']}" + (f", sévérité {SEVERITY.get(r['severity'], r['severity'])}" if r["severity"] else ""))
st.markdown(f"Statut : **{STATUS[r['approval_status']]}**. Produit par `{r['agent_name']}` ({r['reasoner']}).")

facts_col, hyp_col, act_col = st.columns(3, gap="medium")
with facts_col:
    st.markdown("**Faits mesurés**")
    for f in r["facts"]:
        st.markdown(f'<div class="ds-fact"><span class="ds-tag">{f["id"]}</span>{f["statement"]}'
                    f'<div class="ds-meta">Sources : {", ".join(f["sources"])}</div></div>', unsafe_allow_html=True)
with hyp_col:
    st.markdown("**Hypothèses à confirmer**")
    confidence = {"high": "confiance haute", "medium": "confiance moyenne", "low": "confiance faible"}
    for h in r["hypotheses"]:
        st.markdown(f'<div class="ds-hyp"><span class="ds-tag">{h["id"]}</span><span class="ds-tag">{confidence[h["confidence"]]}</span>'
                    f'{h["statement"]}<div class="ds-meta">Appuyée par {", ".join(h["supported_by"])}</div></div>', unsafe_allow_html=True)
with act_col:
    st.markdown("**Actions proposées**")
    kinds = {"verification": "vérification", "remediation": "remédiation", "documentation": "documentation"}
    for a in r["recommendations"]:
        gate = "🔒 validation humaine" if a["requires_approval"] else "lecture seule"
        st.markdown(f'<div class="ds-act"><span class="ds-tag">{a["id"]}</span><span class="ds-tag">{kinds[a["kind"]]}</span>{a["action"]}'
                    f'<div class="ds-meta">{gate}, répond à {", ".join(a["addresses"])}</div></div>', unsafe_allow_html=True)

with st.expander(f"Audit : {len(r['tool_calls'])} appels d'outils"):
    st.dataframe(r["tool_calls"], width="stretch")

if r["approval_status"] == "PENDING":
    with st.form(f"decision_{rid}"):
        st.markdown("**Décision**")
        st.caption("Valider le rapport n'exécute aucune action : vous lancez ensuite celles que vous retenez.")
        who = st.text_input("Votre nom")
        note = st.text_input("Commentaire (obligatoire en cas de rejet)")
        ok, ko = st.columns(2)
        approve = ok.form_submit_button("Valider le rapport", type="primary")
        reject = ko.form_submit_button("Rejeter le rapport")
        if approve or reject:
            try:
                if not who.strip():
                    raise ValueError("Indiquez votre nom : chaque décision est tracée.")
                decide(db_path, rid, who.strip(), approve=approve, note=note)
                refresh()
                st.rerun()
            except ValueError as e:
                st.error(str(e))
elif r["decided_by"]:
    decided = pd.Timestamp(r["decided_at"]).tz_convert("Europe/Paris").strftime("%d/%m/%Y à %H:%M")
    st.info(f"Décision : {STATUS[r['approval_status']]} par {r['decided_by']} le {decided}" + (f" ({r['decision_note']})" if r["decision_note"] else ""))
