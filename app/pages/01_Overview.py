import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from common import (
    caption_update, chart, delta, filters, has_data, in_period, keep_pipeline, label_severity, label_status,
    no_data_yet, paths, series_color, since_date, sql, style,
)
from src.monitoring.metrics import compute_ops_metrics
from src.quality.score import compute_scores

st.title("Vue d'ensemble")
if not has_data():
    no_data_yet()
f = filters()
caption_update(f"Indicateurs sur : {f['period_label'].lower()}.")

# ---- indicateurs clés ----
quality_runs = sql("SELECT DISTINCT run_id FROM quality_results ORDER BY result_id DESC LIMIT 2")
scores = [compute_scores(sql("SELECT * FROM quality_results WHERE run_id = ?", (r,)).to_dict("records"))["weighted_score"]
          for r in quality_runs["run_id"]] if not quality_runs.empty else []
gov = sql("SELECT governance_compliance FROM governance_kpis ORDER BY rowid DESC LIMIT 2")
runs = in_period(sql("SELECT * FROM pipeline_runs WHERE status != 'RUNNING'"), "start_time")
runs = runs[runs["pipeline_name"].map(keep_pipeline) & runs["environment"].isin(f["environments"])] if not runs.empty else runs
incidents = sql("SELECT * FROM incidents WHERE status IN ('OPEN', 'ACKNOWLEDGED')")
incidents = incidents[incidents["severity"].isin(f["severities"])] if not incidents.empty else incidents
sales = delta("gold", "sales_daily")
if sales is not None and since_date():
    sales = sales[pd.to_datetime(sales["order_date"]).dt.date >= since_date()]

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Score qualité pondéré", f"{scores[0]:.1f}" if scores else "—",
          delta=f"{scores[0] - scores[1]:+.1f}" if len(scores) == 2 and round(scores[0] - scores[1], 1) != 0 else None,
          help="Conformité des lignes, pondérée par la sévérité des règles (dernier contrôle, comparé au précédent).")
c2.metric("Conformité gouvernance", f"{gov['governance_compliance'].iloc[0]:.0f} %" if not gov.empty else "—",
          help="Part des contrôles de gouvernance réussis (documentation, responsables, classification, lineage).")
success = 100 * runs["status"].isin(["SUCCESS", "WARNING"]).mean() if not runs.empty else None
c3.metric("Runs réussis", f"{success:.0f} %" if success is not None else "—", help=f"{len(runs)} runs sur la période.")
high = int(incidents["severity"].isin(["CRITICAL", "HIGH"]).sum()) if not incidents.empty else 0
c4.metric("Incidents actifs", len(incidents), help=f"Dont {high} de sévérité haute ou critique.")
revenue = float(sales["revenue"].sum()) if sales is not None and not sales.empty else None
c5.metric("Chiffre d'affaires", f"{revenue / 1e6:.2f} M€".replace(".", ",") if revenue is not None else "—",
          help="Commandes valides uniquement : hors annulées et hors quarantaine (gold.sales_daily)."
               + (" Montant exact : " + f"{revenue:,.2f}".replace(",", " ").replace(".", ",") + " €." if revenue is not None else ""))

# ---- ventes ----
left, right = st.columns([3, 2], gap="large")
with left:
    st.subheader("Chiffre d'affaires hebdomadaire")
    if sales is None or sales.empty:
        st.info("La table gold.sales_daily est vide ou absente sur la période. Lancez le pipeline complet.")
    else:
        days = pd.to_datetime(sales["order_date"])
        weekly = sales.assign(week=days.dt.to_period("W").dt.start_time) \
            .groupby("week", as_index=False).agg(revenue=("revenue", lambda s: float(s.sum())), nb_orders=("nb_orders", "sum"))
        # Semaines complètes uniquement : une semaine tronquée par la période ou par la fin des données
        # ressemblerait à une chute des ventes. Un jour sans commande, lui, ne tronque rien.
        start = pd.Timestamp(since_date()) if since_date() else days.min()
        weekly = weekly[(weekly["week"] >= start) & (weekly["week"] + pd.Timedelta(days=6) <= days.max())]
        fig = go.Figure(go.Scatter(
            x=weekly["week"], y=weekly["revenue"], mode="lines", line=dict(width=2, color=series_color(0)),
            customdata=weekly["nb_orders"], hovertemplate="Semaine du %{x|%d/%m/%Y}<br>%{y:,.0f} €<br>%{customdata} commandes<extra></extra>",
        ))
        fig.update_yaxes(ticksuffix=" €", tickformat="~s")
        fig.update_xaxes(tickformat="%d/%m/%Y")
        chart(style(fig))
        st.caption("Semaines complètes uniquement. Les commandes en quarantaine sont exclues : "
                   "le chiffre affiché ne repose que sur des données contrôlées.")

with right:
    st.subheader("Incidents actifs")
    if incidents.empty:
        st.success("Aucun incident actif pour les sévérités sélectionnées.")
    else:
        view = incidents.assign(Incident=incidents["incident_id"].map(lambda i: f"INC-{i:04d}"),
                                Statut=label_status(incidents["status"]), Sévérité=label_severity(incidents["severity"]),
                                Résumé=incidents["summary"])
        st.dataframe(view[["Incident", "Sévérité", "Statut", "Résumé"]], hide_index=True, width="stretch")
        st.page_link("pages/08_AI_Investigation.py", label="Investiguer avec l'agent", icon=":material/troubleshoot:")

# ---- pipelines ----
st.subheader("État des pipelines")
metrics = compute_ops_metrics(paths().tracking_db)["pipelines"]
rows = [{"Pipeline": name, "Dernier statut": p["last_status"], "Durée (s)": p["last_duration_s"], "Lignes lues": p["last_rows_read"],
         "Lignes écrites": p["last_rows_written"], "Heures depuis le dernier succès": p["hours_since_last_success"],
         "Taux de succès (%)": p["success_rate"]} for name, p in metrics.items() if keep_pipeline(name)]
if rows:
    table = pd.DataFrame(rows)
    table["Dernier statut"] = label_status(table["Dernier statut"])
    st.dataframe(table, hide_index=True, width="stretch")
    st.page_link("pages/07_DataOps_Monitoring.py", label="Historique des runs et logs", icon=":material/monitoring:")
