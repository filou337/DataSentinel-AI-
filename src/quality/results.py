"""Persistance SQLite : référentiel des règles (quality_rules) et résultats (quality_results)."""

from __future__ import annotations

import json
from pathlib import Path

from src.monitoring.runs import connect
from src.quality.rules import Rule

SCHEMA = """
CREATE TABLE IF NOT EXISTS quality_rules (
    rule_id       TEXT PRIMARY KEY,
    rule_version  INTEGER NOT NULL,
    dataset       TEXT NOT NULL,
    column_name   TEXT NOT NULL,
    dimension     TEXT NOT NULL,
    severity      TEXT NOT NULL,
    blocking      INTEGER NOT NULL,
    description   TEXT NOT NULL,
    owner_role    TEXT NOT NULL,
    check_json    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quality_results (
    result_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id         TEXT NOT NULL REFERENCES pipeline_runs(run_id),
    rule_id        TEXT NOT NULL,
    rule_version   INTEGER NOT NULL,
    dataset        TEXT NOT NULL,
    column_name    TEXT NOT NULL,
    dimension      TEXT NOT NULL,
    severity       TEXT NOT NULL,
    blocking       INTEGER NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('PASSED', 'FAILED', 'ERROR')),
    rows_checked   INTEGER NOT NULL,
    affected_rows  INTEGER NOT NULL,
    sample_keys    TEXT NOT NULL,
    details        TEXT,
    executed_at    TEXT NOT NULL
);
"""


def _conn(db: Path):
    conn = connect(db)
    conn.executescript(SCHEMA)
    return conn


def sync_rules(db: Path, rules: list[Rule]) -> None:
    conn = _conn(db)
    conn.executemany(
        "INSERT OR REPLACE INTO quality_rules VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (r.rule_id, r.rule_version, r.dataset, r.column, r.dimension, r.severity, int(r.blocking),
             r.description, r.owner_role, json.dumps(r.check.model_dump(), ensure_ascii=False))
            for r in rules
        ],
    )
    conn.commit()
    conn.close()


def save_results(db: Path, results: list[dict]) -> None:
    conn = _conn(db)
    conn.executemany(
        "INSERT INTO quality_results (run_id, rule_id, rule_version, dataset, column_name, dimension, severity, "
        "blocking, status, rows_checked, affected_rows, sample_keys, details, executed_at) "
        "VALUES (:run_id, :rule_id, :rule_version, :dataset, :column_name, :dimension, :severity, :blocking, "
        ":status, :rows_checked, :affected_rows, :sample_keys, :details, :executed_at)",
        [{**r, "blocking": int(r["blocking"]), "sample_keys": json.dumps(r["sample_keys"])} for r in results],
    )
    conn.commit()
    conn.close()


def latest_results(db: Path) -> list[dict]:
    """Résultats du dernier run qualité."""
    conn = _conn(db)
    rows = conn.execute(
        "SELECT * FROM quality_results WHERE run_id = (SELECT run_id FROM quality_results ORDER BY result_id DESC LIMIT 1) "
        "ORDER BY result_id"
    ).fetchall()
    conn.close()
    return [{**dict(r), "sample_keys": json.loads(r["sample_keys"])} for r in rows]
