"""Détection, cycle de vie et indicateurs des incidents.

Les tests rapides simulent des runs directement dans SQLite ; le test Spark rejoue le
scénario du cahier de bout en bout (fichier CRM manquant -> incident -> relance -> clôture)."""

import itertools
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from src.common.config import Paths
from src.datagen.generate import Config, generate, write
from src.incidents import store
from src.incidents.detection import detect, load_monitoring_config
from src.monitoring.metrics import compute_ops_metrics
from src.monitoring.runs import connect
from src.pipeline import rerun_incident, run_pipeline
from src.quality.results import SCHEMA as QUALITY_SCHEMA

_clock = itertools.count()


def _ts() -> str:
    """Horodatages strictement croissants, au format des runs."""
    t = datetime(2026, 11, 27, 8, tzinfo=timezone.utc) + timedelta(minutes=next(_clock))
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@pytest.fixture
def dbp(tmp_path):
    path = tmp_path / "t.db"
    conn = connect(path)
    conn.executescript(QUALITY_SCHEMA)
    conn.close()
    return path


def add_run(dbp, name, status="SUCCESS", rows_read=100, error_code=None, retry_count=0):
    run_id = f"run_{next(_clock):06d}"
    start = _ts()
    conn = connect(dbp)
    conn.execute(
        "INSERT INTO pipeline_runs (run_id, pipeline_name, environment, start_time, end_time, status, rows_read, rows_written, "
        "error_code, error_message, retry_count) VALUES (?, ?, 'TEST', ?, ?, ?, ?, ?, ?, ?, ?)",
        (run_id, name, start, _ts(), status, rows_read, rows_read, error_code, f"erreur {error_code}" if error_code else None, retry_count),
    )
    conn.commit()
    return run_id


def add_quality(dbp, run_id, rule_id, affected, status=None, severity="HIGH", dimension="integrity", blocking=1):
    conn = connect(dbp)
    conn.execute(
        "INSERT INTO quality_results (run_id, rule_id, rule_version, dataset, column_name, dimension, severity, blocking, "
        "status, rows_checked, affected_rows, sample_keys, details, executed_at) VALUES (?, ?, 1, 'erp_orders', 'customer_id', "
        "?, ?, ?, ?, 3000, ?, '[]', NULL, ?)",
        (run_id, rule_id, dimension, severity, blocking, status or ("FAILED" if affected else "PASSED"), affected, _ts()),
    )
    conn.commit()


def incidents(dbp):
    return store.list_incidents(store.db(dbp), include_closed=True)


def test_failed_run_opens_one_incident_then_dedups_and_resolves(dbp):
    r1 = add_run(dbp, "ingest_crm", "FAILED", error_code="SOURCE_FILE_MISSING", retry_count=2)
    assert detect(dbp, [r1]).opened == ["INC-0001"]
    (inc,) = incidents(dbp)
    assert (inc["status"], inc["severity"], inc["category"], inc["error_code"]) == ("OPEN", "HIGH", "source", "SOURCE_FILE_MISSING")
    assert "après 2 relance(s)" in inc["summary"]

    r2 = add_run(dbp, "ingest_crm", "FAILED", error_code="SOURCE_FILE_MISSING")
    report = detect(dbp, [r2])
    assert report.repeated == ["INC-0001"] and not report.opened
    assert incidents(dbp)[0]["occurrence_count"] == 2

    r3 = add_run(dbp, "ingest_crm", "SUCCESS")
    assert detect(dbp, [r3]).resolved == ["INC-0001"]
    inc = incidents(dbp)[0]
    assert inc["status"] == "RESOLVED" and inc["resolved_at"]


def test_resolved_incident_reopens_but_closed_one_does_not(dbp):
    detect(dbp, [add_run(dbp, "silver_crm", "FAILED", error_code="UPSTREAM_MISSING")])
    detect(dbp, [add_run(dbp, "silver_crm")])
    assert detect(dbp, [add_run(dbp, "silver_crm", "FAILED", error_code="UPSTREAM_MISSING")]).reopened == ["INC-0001"]
    assert incidents(dbp)[0]["category"] == "orchestration"

    conn = store.db(dbp)
    store.close(conn, "INC-0001", "alice", "Ordonnancement : silver lancé avant la fin de l'ingestion")
    assert detect(dbp, [add_run(dbp, "silver_crm", "FAILED", error_code="UPSTREAM_MISSING")]).opened == ["INC-0002"]


def test_retries_count_as_one_occurrence(dbp):
    ids = [add_run(dbp, "ingest_crm", "FAILED", error_code="SOURCE_FILE_MISSING", retry_count=n) for n in range(3)]
    report = detect(dbp, ids)
    assert report.opened == ["INC-0001"] and not report.repeated
    inc = incidents(dbp)[0]
    assert inc["occurrence_count"] == 1 and inc["run_id"] == ids[-1]
    first_start = connect(dbp).execute("SELECT start_time FROM pipeline_runs WHERE run_id = ?", (ids[0],)).fetchone()[0]
    assert inc["occurred_at"] == first_start  # MTTD mesuré depuis la première tentative


def test_unrelated_runs_do_not_resolve_an_incident(dbp):
    detect(dbp, [add_run(dbp, "ingest_crm", "FAILED", error_code="SOURCE_FILE_MISSING")])
    assert detect(dbp, [add_run(dbp, "ingest_erp")]).resolved == []
    assert incidents(dbp)[0]["status"] == "OPEN"


def test_quality_thresholds(dbp):
    run = add_run(dbp, "quality_checks", "WARNING")
    add_quality(dbp, run, "ORDER_CUSTOMER_EXISTS", 60)                       # >= 20 -> incident
    add_quality(dbp, run, "ORDER_QUANTITY_POSITIVE", 8)                      # < 20, pas d'historique -> rien
    add_quality(dbp, run, "CUSTOMER_EMAIL_NOT_NULL", 500, severity="MEDIUM")  # sévérité non suivie -> rien
    add_quality(dbp, run, "CRM_FRESHNESS_WITHIN_SLA", 1, dimension="freshness")  # fraîcheur -> toujours
    report = detect(dbp, [run])
    assert len(report.opened) == 2
    keys = {i["dedup_key"]: i for i in incidents(dbp)}
    assert set(keys) == {"QUALITY:ORDER_CUSTOMER_EXISTS", "QUALITY:CRM_FRESHNESS_WITHIN_SLA"}
    assert keys["QUALITY:CRM_FRESHNESS_WITHIN_SLA"]["category"] == "source"
    assert keys["QUALITY:ORDER_CUSTOMER_EXISTS"]["category"] == "data"

    # Hausse de 8 à 15 (+87 %) : sous le seuil absolu mais au-dessus du seuil relatif.
    run2 = add_run(dbp, "quality_checks", "WARNING")
    add_quality(dbp, run2, "ORDER_CUSTOMER_EXISTS", 0)
    add_quality(dbp, run2, "ORDER_QUANTITY_POSITIVE", 15)
    add_quality(dbp, run2, "CRM_FRESHNESS_WITHIN_SLA", 1, dimension="freshness")
    report = detect(dbp, [run2])
    assert report.resolved == ["INC-0001"]
    assert report.repeated == ["INC-0002"]
    assert len(report.opened) == 1 and incidents(dbp)[0]["dedup_key"] == "QUALITY:ORDER_QUANTITY_POSITIVE"


def test_rule_in_error_neither_opens_nor_resolves(dbp):
    run = add_run(dbp, "quality_checks", "WARNING")
    add_quality(dbp, run, "ORDER_CUSTOMER_EXISTS", 60)
    detect(dbp, [run])
    run2 = add_run(dbp, "quality_checks", "WARNING")
    add_quality(dbp, run2, "ORDER_CUSTOMER_EXISTS", 0, status="ERROR")
    report = detect(dbp, [run2])
    assert not report.resolved and not report.opened
    assert incidents(dbp)[0]["status"] == "OPEN"


def test_volume_drop(dbp):
    detect(dbp, [add_run(dbp, "ingest_erp", rows_read=3050)])
    report = detect(dbp, [add_run(dbp, "ingest_erp", rows_read=1050)])
    (inc,) = incidents(dbp)
    assert report.opened == ["INC-0001"] and inc["severity"] == "MEDIUM" and "-66 %" in inc["summary"]
    assert detect(dbp, [add_run(dbp, "ingest_erp", rows_read=3050)]).resolved == ["INC-0001"]


def test_lifecycle_rules(dbp):
    detect(dbp, [add_run(dbp, "ingest_crm", "FAILED", error_code="SOURCE_FILE_MISSING")])
    conn = store.db(dbp)
    store.acknowledge(conn, "INC-0001", "alice", "je regarde", severity="CRITICAL")
    inc = store.get(conn, "inc-1")
    assert inc["status"] == "ACKNOWLEDGED" and inc["severity"] == "CRITICAL"
    with pytest.raises(store.IncidentError, match="OPEN"):
        store.acknowledge(conn, "INC-0001", "bob")
    with pytest.raises(store.IncidentError, match="cause racine"):
        store.close(conn, "INC-0001", "alice", "  ")
    store.close(conn, "INC-0001", "alice", "Extraction CRM non déposée", "Fichier redéposé")
    with pytest.raises(store.IncidentError, match="déjà clôturé"):
        store.close(conn, "INC-0001", "alice", "x")
    with pytest.raises(store.IncidentError, match="introuvable"):
        store.get(conn, "INC-0042")
    types = [e["event_type"] for e in store.events(conn, 1)]
    assert types == ["DETECTED", "ACKNOWLEDGED", "CLOSED"]
    assert "sans vérification automatique" in store.events(conn, 1)[-1]["message"]


def test_ops_metrics(dbp):
    detect(dbp, [add_run(dbp, "ingest_crm", "FAILED", error_code="SOURCE_FILE_MISSING")])
    detect(dbp, [add_run(dbp, "ingest_crm")])
    add_run(dbp, "ingest_erp")
    m = compute_ops_metrics(dbp, now=datetime(2026, 11, 27, 12, tzinfo=timezone.utc))
    assert m["pipeline_success_rate"] == pytest.approx(66.67)
    assert m["incidents_total"] == 1 and m["mttr_hours"] is not None and m["mttd_minutes"] is not None
    assert m["incident_backlog"]["HIGH"]["count"] == 1  # RESOLVED mais pas encore documenté
    assert m["pipelines"]["ingest_crm"]["success_rate"] == 50.0
    assert m["pipelines"]["ingest_crm"]["last_status"] == "SUCCESS"


def test_monitoring_config_is_coherent():
    cfg = load_monitoring_config()
    assert set(cfg["retry"]["retryable_error_codes"]) <= set(cfg["incidents"]["error_categories"])
    assert 0 < cfg["incidents"]["volume_drop_ratio"] < 1


# ---------------- scénario de bout en bout (Spark) ----------------

@pytest.mark.spark
def test_crm_missing_file_scenario_end_to_end(spark, tmp_path):
    """Cahier, section 7 : fichier CRM manquant -> FAILED -> incident -> relance validée -> vérifié -> clôturé."""
    paths = Paths.under(tmp_path)
    write(paths.raw, *generate(Config()))
    baseline = run_pipeline(paths)
    # Situation de départ : les deux incidents « données » du jeu de démo (orphelins + fraîcheur CRM).
    assert len(baseline.incidents.opened) == 2

    # L'agent relie les commandes orphelines au retard du CRM, sur les données réelles du pipeline.
    from src.agents.graph import investigate

    fk = next(i for i in store.list_incidents(store.db(paths.tracking_db)) if i["dedup_key"] == "QUALITY:ORDER_CUSTOMER_EXISTS")
    report = investigate(paths.tracking_db, fk["incident_id"])["report"]
    assert "Désynchronisation" in report.hypotheses[0].statement and report.hypotheses[0].confidence == "high"
    assert any("73.5 h" in f.statement for f in report.facts)  # 04:29:34 UTC -> 06:00 UTC

    crm_file = paths.raw / "crm" / "customers.csv"
    backup = crm_file.read_bytes()
    crm_file.unlink()
    retry = {"retryable_error_codes": ["SOURCE_FILE_MISSING"], "max_retries": 2, "delay_seconds": 0}
    failed = run_pipeline(paths, steps=("ingest",), sources=("crm",), retry=retry)
    assert failed["ingest_crm"] == "FAILED (SOURCE_FILE_MISSING)"
    (ref,) = failed.incidents.opened
    conn = sqlite3.connect(paths.tracking_db)
    retries = [r for (r,) in conn.execute("SELECT retry_count FROM pipeline_runs WHERE pipeline_name = 'ingest_crm' AND status = 'FAILED' ORDER BY start_time")]
    assert retries == [0, 1, 2]

    store.acknowledge(store.db(paths.tracking_db), ref, "operateur", "fichier absent du dépôt")
    crm_file.write_bytes(backup)  # l'opérateur vérifie que le fichier est de nouveau disponible
    rerun = rerun_incident(paths, ref, "operateur", retry=retry)
    assert rerun["ingest_crm"] == "OK"
    assert list(rerun) == ["ingest_crm", "silver_crm", "quality_checks", "gold_sales_daily", "governance_checks"]
    assert ref in rerun.incidents.resolved

    store.close(store.db(paths.tracking_db), ref, "operateur", "Extraction CRM non déposée à l'heure", "Fichier redéposé puis relance validée")
    inc = store.get(store.db(paths.tracking_db), ref)
    assert inc["status"] == "CLOSED" and inc["resolved_at"] and inc["root_cause"]
    types = [e["event_type"] for e in store.events(store.db(paths.tracking_db), ref)]
    assert types == ["DETECTED", "ACKNOWLEDGED", "RERUN_APPROVED", "RESOLVED", "RERUN_COMPLETED", "CLOSED"]
    assert inc["occurrence_count"] == 1  # 3 tentatives = 1 seule panne

    # Logs structurés : copie JSON Lines exploitable par un outil externe.
    lines = [json.loads(line) for line in (paths.logs / "pipeline.jsonl").read_text().splitlines()]
    assert any(line["error_code"] == "SOURCE_FILE_MISSING" for line in lines)
    assert {"timestamp", "run_id", "pipeline", "level", "message"} <= set(lines[0])

    m = compute_ops_metrics(paths.tracking_db)
    assert m["mttr_hours"] is not None and m["pipelines"]["ingest_crm"]["last_status"] == "SUCCESS"
