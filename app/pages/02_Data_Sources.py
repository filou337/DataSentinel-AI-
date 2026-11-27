import json

import pandas as pd
import streamlit as st

from common import caption_update, delta, filters, has_data, in_period, label_status, no_data_yet, paths, sql, ts
from src.common.config import load_datasets

st.title("Sources")
if not has_data():
    no_data_yet()
f = filters()
caption_update("Contrat d'interface : config/datasets.yaml.")

meta_path = paths().raw / "extract_metadata.json"
extracts = json.loads(meta_path.read_text(encoding="utf-8"))["sources"] if meta_path.exists() else {}

for source in f["sources"]:
    st.subheader("ERP : commandes et produits" if source == "ERP" else "CRM : clients et prospects")
    ingest = sql("SELECT * FROM pipeline_runs WHERE pipeline_name = ? ORDER BY start_time DESC", (f"ingest_{source.lower()}",))
    extract = extracts.get(source.lower(), {})

    c1, c2, c3, c4 = st.columns(4)
    if not ingest.empty:
        last = ingest.iloc[0]
        c1.metric("Dernière ingestion", label_status(pd.Series([last["status"]])).iloc[0])
        c2.metric("Lignes lues", int(last["rows_read"]))
    else:
        c1.metric("Dernière ingestion", "jamais")
    if extract.get("extracted_at"):
        c3.metric("Extraction source", pd.Timestamp(extract["extracted_at"]).strftime("%d/%m/%Y %H:%M"))
    if extract.get("freshness_sla_hours"):
        c4.metric("Délai de fraîcheur attendu", f"{extract['freshness_sla_hours']} h")

    for spec in [s for s in load_datasets(source) if s.table in f["datasets"]]:
        with st.expander(f"{spec.table} : {spec.file}", expanded=False):
            bronze = delta("bronze", spec.table)
            if bronze is None:
                st.info("Pas encore ingéré en Bronze.")
            else:
                batches = bronze.groupby("run_id", as_index=False).agg(
                    lignes=("record_hash", "size"), ingéré_le=("ingestion_timestamp", "max"), empreinte=("file_hash", "first"))
                batches["empreinte"] = batches["empreinte"].str[:12]
                st.markdown(f"**{len(batches)} lot(s) en Bronze**, clé métier `{spec.business_key}`")
                st.dataframe(batches.sort_values("ingéré_le", ascending=False), hide_index=True, width="stretch")

            actual = sql("SELECT column_name, data_type FROM data_columns WHERE asset_id = ?", (f"silver.{spec.table}",))
            types = {c: t for c, t in zip(actual["column_name"], actual["data_type"]) if t} if not actual.empty else {}

            def conformity(column: str, expected: str) -> str:
                if column not in types:
                    return "— table Silver absente"
                return "✅" if types[column].startswith(expected.split("(")[0]) else "❌"

            contract = pd.DataFrame([{"Colonne": c, "Type attendu": t, "Type en Silver": types.get(c, "—"), "Conforme": conformity(c, t)}
                                     for c, t in spec.columns.items()])
            st.markdown("**Contrat de colonnes**")
            st.dataframe(contract, hide_index=True, width="stretch")

    errors = sql("SELECT l.timestamp, r.pipeline_name, l.level, l.error_code, l.message FROM pipeline_logs l "
                 "JOIN pipeline_runs r USING (run_id) WHERE r.pipeline_name = ? AND l.level != 'INFO' ORDER BY l.log_id DESC",
                 (f"ingest_{source.lower()}",))
    errors = in_period(errors, "timestamp")
    if errors.empty:
        st.caption("Aucune erreur d'ingestion sur la période.")
    else:
        st.markdown(f"**Erreurs et avertissements d'ingestion ({len(errors)})**")
        errors["timestamp"] = ts(errors["timestamp"]).dt.tz_convert("Europe/Paris").dt.strftime("%d/%m %H:%M:%S")
        st.dataframe(errors, hide_index=True, width="stretch")
