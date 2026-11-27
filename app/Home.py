"""Point d'entrée Streamlit : navigation, filtres globaux.

    streamlit run app/Home.py
"""

import streamlit as st

from common import inject_style, sidebar_filters

st.set_page_config(page_title="DataSentinel AI", page_icon=":material/shield:", layout="wide")

pages = {
    "Pilotage": [
        st.Page("pages/01_Overview.py", title="Vue d'ensemble", icon=":material/explore:", default=True),
    ],
    "Données": [
        st.Page("pages/02_Data_Sources.py", title="Sources", icon=":material/input:"),
        st.Page("pages/03_Data_Quality.py", title="Qualité", icon=":material/rule:"),
        st.Page("pages/04_Data_Catalog.py", title="Catalogue", icon=":material/menu_book:"),
        st.Page("pages/05_Data_Lineage.py", title="Lineage", icon=":material/account_tree:"),
        st.Page("pages/06_Governance.py", title="Gouvernance", icon=":material/account_balance:"),
    ],
    "Exploitation": [
        st.Page("pages/07_DataOps_Monitoring.py", title="Supervision DataOps", icon=":material/monitoring:"),
        st.Page("pages/08_AI_Investigation.py", title="Investigation IA", icon=":material/troubleshoot:"),
    ],
}

inject_style()
nav = st.navigation(pages)
with st.sidebar:
    st.markdown("### DataSentinel AI")
    st.caption("Qualité, gouvernance et exploitation des données ERP et CRM")
sidebar_filters()
nav.run()
