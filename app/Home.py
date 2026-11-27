"""Point d'entrée Streamlit : navigation, filtres globaux.

    streamlit run app/Home.py
"""

import streamlit as st

from common import sidebar_filters

st.set_page_config(page_title="DataSentinel AI", page_icon="🛡️", layout="wide")

pages = {
    "Pilotage": [
        st.Page("pages/01_Overview.py", title="Vue d'ensemble", icon="🧭", default=True),
    ],
    "Données": [
        st.Page("pages/02_Data_Sources.py", title="Sources", icon="📥"),
        st.Page("pages/03_Data_Quality.py", title="Qualité", icon="✅"),
        st.Page("pages/04_Data_Catalog.py", title="Catalogue", icon="📚"),
        st.Page("pages/05_Data_Lineage.py", title="Lineage", icon="🔗"),
        st.Page("pages/06_Governance.py", title="Gouvernance", icon="🏛️"),
    ],
    "Exploitation": [
        st.Page("pages/07_DataOps_Monitoring.py", title="Supervision DataOps", icon="📈"),
        st.Page("pages/08_AI_Investigation.py", title="Investigation IA", icon="🔎"),
    ],
}

nav = st.navigation(pages)
with st.sidebar:
    st.markdown("### DataSentinel AI")
    st.caption("Qualité, gouvernance et exploitation des données ERP et CRM")
sidebar_filters()
nav.run()
