"""Persistance SQLite du catalogue (modèle de données du cahier, section 10)
et des résultats de gouvernance. Le catalogue est resynchronisé à chaque run."""

from __future__ import annotations

import json
from pathlib import Path

from src.governance.catalog import Catalog
from src.monitoring.runs import connect

SCHEMA = """
CREATE TABLE IF NOT EXISTS data_owners (
    owner_id TEXT PRIMARY KEY, name_or_role TEXT NOT NULL, team TEXT NOT NULL, contact_reference TEXT
);
CREATE TABLE IF NOT EXISTS data_assets (
    asset_id TEXT PRIMARY KEY, asset_name TEXT NOT NULL, layer TEXT NOT NULL, source_system TEXT,
    description TEXT, owner_id TEXT, steward_id TEXT, refresh TEXT, critical INTEGER NOT NULL,
    sensitivity TEXT, exists_physically INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS data_columns (
    asset_id TEXT NOT NULL REFERENCES data_assets(asset_id), column_name TEXT NOT NULL,
    data_type TEXT, business_name TEXT, business_definition TEXT, classification TEXT,
    nullable INTEGER, documented INTEGER NOT NULL, PRIMARY KEY (asset_id, column_name)
);
CREATE TABLE IF NOT EXISTS lineage_edges (
    from_asset TEXT NOT NULL, to_asset TEXT NOT NULL, transformation_name TEXT NOT NULL, pipeline_name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS glossary_terms (
    term TEXT PRIMARY KEY, definition TEXT NOT NULL, owner_id TEXT NOT NULL, formula TEXT, related_assets TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS governance_checks (
    check_id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, asset_id TEXT NOT NULL,
    check_type TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('PASSED', 'FAILED')),
    checked_at TEXT NOT NULL, evidence TEXT
);
CREATE TABLE IF NOT EXISTS governance_kpis (
    run_id TEXT PRIMARY KEY, metadata_coverage REAL, classification_coverage REAL,
    ownership_coverage REAL, lineage_coverage REAL, governance_compliance REAL
);
"""
SENSITIVITY_ORDER = ["public", "interne", "confidentiel", "personnel"]


def _conn(db: Path):
    conn = connect(db)
    conn.executescript(SCHEMA)
    return conn


def sync_catalog(db: Path, catalog: Catalog, schemas: dict[str, dict[str, str] | None]) -> None:
    conn = _conn(db)
    with conn:
        for table in ("data_columns", "data_assets", "data_owners", "lineage_edges", "glossary_terms"):
            conn.execute(f"DELETE FROM {table}")
        conn.executemany("INSERT INTO data_owners VALUES (?, ?, ?, ?)",
                         [(o.owner_id, o.name_or_role, o.team, o.contact_reference) for o in catalog.owners.values()])
        for a in catalog.assets.values():
            schema = schemas.get(a.asset_id)
            # Colonnes réelles si la table existe, sinon colonnes documentées (type inconnu).
            names = list(schema) if schema else list(catalog.business_columns(a))
            docs = {c: catalog.column_doc(a, c) for c in names}
            levels = [d.classification for d in docs.values() if d and d.classification]
            sensitivity = max(levels, key=SENSITIVITY_ORDER.index) if levels else None
            conn.execute(
                "INSERT INTO data_assets VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (a.asset_id, a.table, a.layer, a.source_system, a.description, a.owner_id, a.steward_id,
                 a.refresh, int(a.critical), sensitivity, int(schema is not None)),
            )
            conn.executemany(
                "INSERT INTO data_columns VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [(a.asset_id, c, (schema or {}).get(c), d and d.business_name, d and d.definition,
                  d and d.classification, d and int(d.nullable), int(d is not None)) for c, d in docs.items()],
            )
        conn.executemany("INSERT INTO lineage_edges VALUES (?, ?, ?, ?)",
                         [(e.from_asset, e.to_asset, e.transformation_name, e.pipeline_name) for e in catalog.edges])
        conn.executemany("INSERT INTO glossary_terms VALUES (?, ?, ?, ?, ?)",
                         [(t.term, t.definition, t.owner_id, t.formula, json.dumps(t.related_assets)) for t in catalog.terms])
    conn.close()


def save_checks(db: Path, checks: list[dict], kpis: dict, run_id: str) -> None:
    conn = _conn(db)
    with conn:
        conn.executemany(
            "INSERT INTO governance_checks (run_id, asset_id, check_type, status, checked_at, evidence) "
            "VALUES (:run_id, :asset_id, :check_type, :status, :checked_at, :evidence)",
            checks,
        )
        conn.execute("INSERT INTO governance_kpis VALUES (:run_id, :metadata_coverage, :classification_coverage, "
                     ":ownership_coverage, :lineage_coverage, :governance_compliance)", {"run_id": run_id, **kpis})
    conn.close()


def latest_governance(db: Path) -> tuple[dict | None, list[dict]]:
    conn = _conn(db)
    kpi = conn.execute("SELECT * FROM governance_kpis ORDER BY rowid DESC LIMIT 1").fetchone()
    checks = conn.execute("SELECT * FROM governance_checks WHERE run_id = ? ORDER BY check_id", (kpi["run_id"],)).fetchall() if kpi else []
    conn.close()
    return (dict(kpi) if kpi else None), [dict(c) for c in checks]
