"""Application Streamlit : chaque page s'affiche sans erreur, quel que soit l'état des données,
et les actions opérateur (investigation, décision, prise en charge) sont tracées."""

from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from src.common.config import Paths
from src.datagen.generate import Config, generate, write
from src.incidents import store
from tests.test_agents import _quality_run  # état type de la démo, sans Spark
from tests.test_incidents import add_run

HOME = str(Path(__file__).resolve().parents[1] / "app" / "Home.py")
PAGES = ["pages/01_Overview.py", "pages/02_Data_Sources.py", "pages/03_Data_Quality.py", "pages/04_Data_Catalog.py",
         "pages/05_Data_Lineage.py", "pages/06_Governance.py", "pages/07_DataOps_Monitoring.py", "pages/08_AI_Investigation.py"]


def app(root: Path, monkeypatch) -> AppTest:
    monkeypatch.setenv("DATASENTINEL_ROOT", str(root))
    at = AppTest.from_file(HOME, default_timeout=60)
    at.run()
    return at


def render(at: AppTest, page: str) -> AppTest:
    at.switch_page(page).run()
    assert not at.exception, f"{page} : {[e.value for e in at.exception]}"
    return at


def test_every_page_explains_what_to_do_when_there_is_no_data(tmp_path, monkeypatch):
    at = app(tmp_path, monkeypatch)
    for page in PAGES:
        render(at, page)
        assert any("make data && make run" in i.value for i in at.info), page


@pytest.fixture
def partial_root(tmp_path):
    """Base SQLite remplie (runs, qualité, incidents, catalogue), mais aucune table Delta."""
    from src.governance.catalog import load_catalog
    from src.governance.store import sync_catalog
    from src.incidents.detection import detect
    from src.monitoring.runs import connect
    from src.quality.results import SCHEMA, sync_rules
    from src.quality.rules import load_rules

    paths = Paths.under(tmp_path)
    write(paths.raw, *generate(Config()))
    db = paths.tracking_db
    conn = connect(db)
    conn.executescript(SCHEMA)
    conn.close()
    sync_rules(db, load_rules())
    sync_catalog(db, load_catalog(), {})
    detect(db, [add_run(db, "ingest_erp", rows_read=3050), add_run(db, "ingest_crm", rows_read=908)])
    detect(db, [_quality_run(db)])
    return tmp_path


def test_pages_render_with_partial_data(partial_root, monkeypatch):
    at = app(partial_root, monkeypatch)
    for page in PAGES:
        render(at, page)
    render(at, "pages/01_Overview.py")
    assert [m.value for m in at.metric if m.label == "Incidents actifs"] == ["2"]
    assert any("gold.sales_daily" in i.value for i in at.info)  # Gold absent : état vide explicite


def test_operator_actions_are_traced(partial_root, monkeypatch):
    db = Paths.under(partial_root).tracking_db
    at = app(partial_root, monkeypatch)

    render(at, "pages/08_AI_Investigation.py")
    at.button[0].click().run()  # Lancer l'investigation
    assert not at.exception
    assert any("Faits mesurés" in md.value for md in at.markdown)
    form_inputs = at.text_input
    form_inputs[0].input("alice")
    approve = next(b for b in at.button if b.label == "Valider le rapport")
    approve.click().run()
    assert not at.exception
    from src.agents.report import get_report

    conn = store.db(db)
    rid = conn.execute("SELECT MAX(report_id) FROM agent_reports").fetchone()[0]
    assert get_report(db, rid)["approval_status"] == "APPROVED" and get_report(db, rid)["decided_by"] == "alice"

    render(at, "pages/07_DataOps_Monitoring.py")
    who = next(t for t in at.text_input if t.label == "Votre nom")
    who.input("bob")
    next(b for b in at.button if b.label == "Prendre en charge").click().run()
    assert not at.exception
    statuses = {r["status"] for r in store.list_incidents(store.db(db))}
    assert "ACKNOWLEDGED" in statuses


def test_personal_data_masked_by_default(monkeypatch, tmp_path):
    """mask_personal s'appuie sur la classification du catalogue."""
    import pandas as pd

    from src.governance.catalog import load_catalog
    from src.governance.store import sync_catalog

    paths = Paths.under(tmp_path)
    sync_catalog(paths.tracking_db, load_catalog(), {})
    monkeypatch.setenv("DATASENTINEL_ROOT", str(tmp_path))

    script = '''
import pandas as pd, streamlit as st
from common import mask_personal
df = pd.DataFrame({"lead_id": ["L1"], "email": ["alice@example.com"]})
st.dataframe(mask_personal(df, "quarantine.crm_leads", key="t"))
'''
    import sys

    sys.path.insert(0, str(Path(HOME).parent))
    at = AppTest.from_string(script).run()
    assert not at.exception
    shown = at.dataframe[0].value
    assert shown["email"].iloc[0] == "••••••" and shown["lead_id"].iloc[0] == "L1"
    at.toggle[0].set_value(True).run()
    assert at.dataframe[0].value["email"].iloc[0] == "alice@example.com"


@pytest.mark.spark
def test_pages_render_on_full_pipeline(spark, tmp_path, monkeypatch):
    from src.pipeline import run_pipeline

    paths = Paths.under(tmp_path)
    write(paths.raw, *generate(Config()))
    run_pipeline(paths)
    at = app(tmp_path, monkeypatch)
    for page in PAGES:
        render(at, page)
    render(at, "pages/03_Data_Quality.py")
    assert [m.value for m in at.metric if m.label == "Lignes en quarantaine"] == ["105"]
    render(at, "pages/01_Overview.py")
    revenue = next(m.value for m in at.metric if m.label == "Chiffre d'affaires")
    assert revenue.endswith("€") and revenue != "—"
