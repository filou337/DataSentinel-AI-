"""Agents : diagnostics fondés sur les outils, garde-fous, validation humaine.

L'état de la plateforme est construit dans SQLite avec les vrais modules (règles,
catalogue, détection) : pas besoin de Spark."""

import sqlite3

import pytest

from src.agents.advisors import governance_review, quality_priorities
from src.agents.graph import build_graph, investigate
from src.agents.report import Fact, GuardrailViolation, Hypothesis, Recommendation, Report, decide, get_report, validate
from src.agents.tools import Toolbox, ToolError
from src.governance.catalog import load_catalog
from src.governance.store import save_checks, sync_catalog
from src.incidents import store
from src.incidents.detection import detect
from src.quality.results import sync_rules
from src.quality.rules import load_rules
from tests.test_incidents import add_quality, add_run


def _log(db, run_id, level, code, message):
    conn = sqlite3.connect(db)
    conn.execute("INSERT INTO pipeline_logs (run_id, timestamp, level, error_code, message) VALUES (?, '2026-11-27T08:00:00Z', ?, ?, ?)",
                 (run_id, level, code, message))
    conn.commit()


def _quality_run(db, orphans=60, freshness_failed=True):
    run = add_run(db, "quality_checks", "WARNING")
    add_quality(db, run, "ORDER_CUSTOMER_EXISTS", orphans)
    conn = sqlite3.connect(db)
    conn.execute(
        "INSERT INTO quality_results (run_id, rule_id, rule_version, dataset, column_name, dimension, severity, blocking, status, "
        "rows_checked, affected_rows, sample_keys, details, executed_at) VALUES (?, 'CRM_FRESHNESS_WITHIN_SLA', 1, 'crm_customers', "
        "'updated_at', 'freshness', 'HIGH', 0, ?, 1, ?, '[]', ?, '2026-11-27T08:00:00Z')",
        (run, "FAILED" if freshness_failed else "PASSED", int(freshness_failed),
         "dernière mise à jour 2026-11-24 05:29, âge 72.5 h (SLA 24 h)" if freshness_failed else "âge 2.0 h (SLA 24 h)"),
    )
    conn.execute("UPDATE quality_results SET sample_keys = '[\"O000015\", \"O000046\"]' WHERE rule_id = 'ORDER_CUSTOMER_EXISTS'")
    conn.commit()
    return run


@pytest.fixture
def platform(dbp):
    """État type de la démo : ingestions OK, contrôle qualité en échec, incidents ouverts."""
    sync_rules(dbp, load_rules())
    sync_catalog(dbp, load_catalog(), {})
    detect(dbp, [add_run(dbp, "ingest_erp", rows_read=3050), add_run(dbp, "ingest_crm", rows_read=908)])
    detect(dbp, [_quality_run(dbp)])
    return dbp


def by_key(db, key):
    return next(i for i in store.list_incidents(store.db(db), True) if i["dedup_key"] == key)


def test_referential_incident_links_orphans_to_crm_delay(platform):
    inc = by_key(platform, "QUALITY:ORDER_CUSTOMER_EXISTS")
    state = investigate(platform, inc["incident_id"])
    assert state["trace"] == ["load_context", "quality_agent", "investigation_agent", "recommendation_agent", "guardrail", "persist"]
    report = get_report(platform, state["report_id"])
    assert report["incident_type"] == "REFERENTIAL_INTEGRITY" and report["approval_status"] == "PENDING"

    facts = {f["id"]: f for f in report["facts"]}
    (h,) = report["hypotheses"]
    assert "Désynchronisation" in h["statement"] and h["confidence"] == "high"
    supporting = " ".join(facts[f]["statement"] for f in h["supported_by"])
    assert "CRM_FRESHNESS_WITHIN_SLA" in supporting and "silver.crm_customers" in supporting
    assert all(f["sources"] for f in report["facts"])

    kinds = {(a["kind"], a["requires_approval"]) for a in report["recommendations"]}
    assert kinds == {("verification", False), ("remediation", True)}
    assert "O000015" in " ".join(a["action"] for a in report["recommendations"])
    assert {"get_quality_results", "get_rule_definition", "get_lineage"} <= {c["tool"] for c in report["tool_calls"]}

    # L'agent n'agit pas : l'incident est inchangé, seul un événement est ajouté.
    assert by_key(platform, "QUALITY:ORDER_CUSTOMER_EXISTS")["status"] == "OPEN"
    assert store.events(store.db(platform), inc["incident_id"])[-1]["event_type"] == "AGENT_REPORT"


def test_without_crm_delay_the_agent_does_not_claim_a_desync(dbp):
    sync_rules(dbp, load_rules())
    sync_catalog(dbp, load_catalog(), {})
    detect(dbp, [_quality_run(dbp, freshness_failed=False)])
    report = investigate(dbp, by_key(dbp, "QUALITY:ORDER_CUSTOMER_EXISTS")["incident_id"], persist_report=False)["report"]
    (h,) = report.hypotheses
    assert "Désynchronisation" not in h.statement and "incomplet" in h.statement and h.confidence == "medium"


def test_freshness_incident_points_to_dependent_incidents(platform):
    fk = by_key(platform, "QUALITY:ORDER_CUSTOMER_EXISTS")
    report = investigate(platform, by_key(platform, "QUALITY:CRM_FRESHNESS_WITHIN_SLA")["incident_id"], persist_report=False)["report"]
    assert report.incident_type == "FRESHNESS"
    assert any(store.label(fk["incident_id"]) in h.statement for h in report.hypotheses)
    assert any("même fichier ne changerait rien" in r.action for r in report.recommendations)


def test_run_failure_skips_quality_agent_and_detects_recurrence(platform):
    for n in range(2):  # deux pannes successives, la première clôturée
        run = add_run(platform, "ingest_crm", "FAILED", error_code="SOURCE_FILE_MISSING", retry_count=2)
        _log(platform, run, "ERROR", "SOURCE_FILE_MISSING", "Fichier source absent : crm/customers.csv")
        detect(platform, [run])
        inc = by_key(platform, "RUN_FAILED:ingest_crm")
        if n == 0:
            store.close(store.db(platform), inc["incident_id"], "op", "dépôt en retard")

    state = investigate(platform, inc["incident_id"], persist_report=False)
    assert "quality_agent" not in state["trace"]
    report = state["report"]
    assert any("crm/customers.csv" in f.statement for f in report.facts)
    assert "récurrent" in report.hypotheses[0].statement
    assert any("rerun" in r.action and r.requires_approval for r in report.recommendations)


def test_guardrail_rejects_unsourced_or_unsafe_reports():
    fact = Fact(id="F1", statement="60 commandes orphelines", sources=["quality_result:1"])
    hyp = Hypothesis(id="H1", statement="désynchronisation", confidence="high", supported_by=["F1"])
    rec = Recommendation(id="A1", action="relancer", kind="remediation", requires_approval=True, addresses=["H1"])
    ok = Report(agent_name="t", reasoner="t", facts=[fact], hypotheses=[hyp], recommendations=[rec])
    validate(ok, {"quality_result:1"})

    with pytest.raises(GuardrailViolation, match="non renvoyées"):
        validate(ok, {"quality_result:2"})  # source inventée
    bad_hyp = ok.model_copy(update={"hypotheses": [hyp.model_copy(update={"supported_by": ["F9"]})]})
    with pytest.raises(GuardrailViolation, match="faits inexistants"):
        validate(bad_hyp, {"quality_result:1"})
    unsafe = ok.model_copy(update={"recommendations": [rec.model_copy(update={"requires_approval": False})]})
    with pytest.raises(GuardrailViolation, match="sans validation humaine"):
        validate(unsafe, {"quality_result:1"})
    with pytest.raises(ValueError):
        Fact(id="F2", statement="affirmation sans source", sources=[])


def test_tools_are_read_only_whitelisted_and_redacted(platform):
    tb = Toolbox(platform)
    with pytest.raises(ToolError, match="non autorisé"):
        tb.call("execute_sql", sql="DELETE FROM incidents")
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        tb._conn().execute("DELETE FROM incidents")

    conn = sqlite3.connect(platform)
    conn.execute("UPDATE incidents SET summary = 'contact alice.martin1@example.com / +33 6 47 87 80 82' WHERE incident_id = 1")
    conn.commit()
    summary = tb.call("get_incident", incident_id=1)["summary"]
    assert "example.com" not in summary and "47 87" not in summary and "[email masqué]" in summary
    assert [c.tool for c in tb.calls] == ["get_incident"]


def test_human_decision(platform):
    state = investigate(platform, by_key(platform, "QUALITY:ORDER_CUSTOMER_EXISTS")["incident_id"])
    rid = state["report_id"]
    with pytest.raises(ValueError, match="motivé"):
        decide(platform, rid, "alice", approve=False)
    decide(platform, rid, "alice", approve=True, note="demande d'extraction envoyée")
    r = get_report(platform, rid)
    assert (r["approval_status"], r["decided_by"]) == ("APPROVED", "alice")
    with pytest.raises(ValueError, match="aucune décision attendue"):
        decide(platform, rid, "bob", approve=False, note="trop tard")
    events = [e["event_type"] for e in store.events(store.db(platform), r["incident_id"])]
    assert events[-2:] == ["AGENT_REPORT", "REPORT_APPROVED"]
    assert by_key(platform, "QUALITY:ORDER_CUSTOMER_EXISTS")["status"] == "OPEN"  # valider ≠ résoudre


def test_quality_priorities(platform):
    ranked = quality_priorities(platform)
    assert ranked[0]["rule_id"] == "ORDER_CUSTOMER_EXISTS"  # HIGH + bloquante
    assert "incident INC-" in ranked[0]["reasons"]
    assert ranked[-1]["rule_id"] == "CRM_FRESHNESS_WITHIN_SLA"  # HIGH, non bloquante


def test_governance_agent_drafts_missing_documentation(platform):
    assert governance_review(platform, persist_report=False) == (None, None)  # rien sans écart

    catalog = load_catalog()
    schemas = {"silver.crm_leads": {"lead_id": "string", "contact_email": "string"}}
    sync_catalog(platform, catalog, schemas)
    checks = [{"run_id": "run_gov", "asset_id": "silver.crm_leads", "check_type": "COLUMNS_DOCUMENTED", "status": "FAILED",
               "checked_at": "2026-11-27T08:00:00Z", "evidence": "manquantes : ['contact_email']"}]
    save_checks(platform, checks, dict.fromkeys(("metadata_coverage", "classification_coverage", "ownership_coverage",
                                                 "lineage_coverage", "governance_compliance"), 50.0), "run_gov")
    report, rid = governance_review(platform)
    assert rid and get_report(platform, rid)["approval_status"] == "PENDING"
    (rec,) = report.recommendations
    assert rec.kind == "documentation" and rec.requires_approval
    assert "contact_email" in rec.action and "classification: personnel" in rec.action


def test_graph_structure():
    nodes = set(build_graph().get_graph().nodes)
    assert {"load_context", "quality_agent", "investigation_agent", "recommendation_agent", "guardrail", "persist"} <= nodes


@pytest.fixture
def dbp(tmp_path):
    from src.monitoring.runs import connect
    from src.quality.results import SCHEMA as QUALITY_SCHEMA

    path = tmp_path / "agents.db"
    conn = connect(path)
    conn.executescript(QUALITY_SCHEMA)
    conn.close()
    return path
