import json

import streamlit as st

from common import caption_update, filters, has_data, no_data_yet, sql

st.title("Catalogue de données")
if not has_data():
    no_data_yet()
caption_update("Source : config/catalog.yaml, types lus dans les tables réelles.")

assets = sql("SELECT * FROM data_assets")
if assets.empty:
    st.info("Catalogue non synchronisé. Lancez `make run` (étape governance).")
    st.stop()

tab_assets, tab_glossary = st.tabs(["Assets et colonnes", "Glossaire métier"])

with tab_assets:
    f = filters()
    c1, c2, c3 = st.columns([2, 1, 1])
    query = c1.text_input("Rechercher une table ou une colonne", placeholder="ex. email, customer_id, sales_daily")
    layers = c2.multiselect("Couche", list(assets["layer"].unique()), default=list(assets["layer"].unique()))
    sensitivities = sorted(assets["sensitivity"].dropna().unique())
    sens = c3.multiselect("Sensibilité", sensitivities, default=sensitivities)

    columns = sql("SELECT * FROM data_columns")
    view = assets[assets["layer"].isin(layers) & (assets["sensitivity"].isin(sens) | assets["sensitivity"].isna())]
    view = view[view["source_system"].isin(f["sources"]) | view["source_system"].isna()]
    if query:
        q = query.lower()
        hits = set(columns.loc[columns["column_name"].str.lower().str.contains(q) | columns["business_name"].fillna("").str.lower().str.contains(q), "asset_id"])
        view = view[view["asset_id"].str.lower().str.contains(q) | view["description"].fillna("").str.lower().str.contains(q) | view["asset_id"].isin(hits)]

    st.markdown(f"**{len(view)} asset(s)**")
    table = view.assign(Critique=view["critical"].map({1: "oui", 0: "non"}), Présent=view["exists_physically"].map({1: "oui", 0: "non"}))
    st.dataframe(table[["asset_id", "layer", "source_system", "owner_id", "steward_id", "sensitivity", "Critique", "Présent", "description"]]
                 .rename(columns={"asset_id": "Asset", "layer": "Couche", "source_system": "Source", "owner_id": "Data Owner",
                                  "steward_id": "Data Steward", "sensitivity": "Sensibilité", "description": "Description"}),
                 hide_index=True, width="stretch")

    if not view.empty:
        asset_id = st.selectbox("Détail de l'asset", view["asset_id"])
        a = view[view["asset_id"] == asset_id].iloc[0]
        owner = sql("SELECT * FROM data_owners WHERE owner_id = ?", (a["owner_id"],))
        st.markdown(f"**{asset_id}** : {a['description']}")
        st.markdown(f"Couche `{a['layer']}`, rafraîchissement {a['refresh']}, sensibilité **{a['sensitivity'] or 'non classée'}**. "
                    + (f"Data Owner : {owner.iloc[0]['name_or_role']} ({owner.iloc[0]['team']})." if not owner.empty else ""))
        cols = columns[columns["asset_id"] == asset_id]
        if cols.empty:
            st.caption("Asset sans colonnes (page applicative).")
        else:
            cols = cols.assign(Documentée=cols["documented"].map({1: "✅", 0: "❌ à documenter"}),
                               Obligatoire=cols["nullable"].map({0: "oui", 1: "non"}))
            st.dataframe(cols[["column_name", "data_type", "business_name", "business_definition", "classification", "Obligatoire", "Documentée"]]
                         .rename(columns={"column_name": "Colonne", "data_type": "Type", "business_name": "Nom métier",
                                          "business_definition": "Définition", "classification": "Classification"}),
                         hide_index=True, width="stretch")
        st.page_link("pages/05_Data_Lineage.py", label="Voir le lineage", icon=":material/account_tree:")

with tab_glossary:
    terms = sql("SELECT * FROM glossary_terms ORDER BY term")
    if terms.empty:
        st.info("Glossaire vide.")
    for _, t in terms.iterrows():
        with st.container(border=True):
            st.markdown(f"**{t['term']}**  \n{t['definition']}")
            if t["formula"]:
                st.code(t["formula"], language=None)
            st.caption(f"Propriétaire : {t['owner_id']}. Assets liés : {', '.join(json.loads(t['related_assets']))}")
