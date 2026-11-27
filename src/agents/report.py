"""Rapport d'investigation structuré, garde-fou de sourcing et persistance (agent_reports).

Le garde-fou refuse tout rapport où :
- un fait ne cite aucune source, ou une source qui n'a pas été renvoyée par un outil ;
- une hypothèse ne s'appuie sur aucun fait existant ;
- une recommandation ne répond à aucune hypothèse ;
- une action de remédiation ne demande pas de validation humaine.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field

from src.incidents.store import add_event
from src.monitoring.runs import _now, connect

SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_reports (
    report_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    incident_id      INTEGER REFERENCES incidents(incident_id),
    agent_name       TEXT NOT NULL,
    reasoner         TEXT NOT NULL,
    incident_type    TEXT,
    severity         TEXT,
    facts            TEXT NOT NULL,
    hypotheses       TEXT NOT NULL,
    recommendations  TEXT NOT NULL,
    tool_calls       TEXT NOT NULL,
    requires_human_approval INTEGER NOT NULL,
    approval_status  TEXT NOT NULL CHECK (approval_status IN ('PENDING', 'APPROVED', 'REJECTED', 'NOT_REQUIRED')),
    created_at       TEXT NOT NULL,
    decided_by       TEXT,
    decided_at       TEXT,
    decision_note    TEXT
);
"""


class Fact(BaseModel):
    id: str
    statement: str
    sources: list[str] = Field(min_length=1)


class Hypothesis(BaseModel):
    id: str
    statement: str
    confidence: Literal["low", "medium", "high"]
    supported_by: list[str] = Field(min_length=1)


class Recommendation(BaseModel):
    id: str
    action: str
    kind: Literal["verification", "remediation", "documentation"]
    requires_approval: bool
    addresses: list[str] = Field(min_length=1)


class Report(BaseModel):
    agent_name: str
    reasoner: str
    incident_id: int | None = None
    incident_type: str | None = None
    severity: str | None = None
    facts: list[Fact]
    hypotheses: list[Hypothesis]
    recommendations: list[Recommendation]

    @property
    def requires_human_approval(self) -> bool:
        return any(r.requires_approval for r in self.recommendations)


class GuardrailViolation(Exception):
    pass


def validate(report: Report, known_sources: set[str]) -> None:
    errors = []
    fact_ids = {f.id for f in report.facts}
    hyp_ids = {h.id for h in report.hypotheses}
    for f in report.facts:
        unknown = [s for s in f.sources if s not in known_sources]
        if unknown:
            errors.append(f"{f.id} cite des sources non renvoyées par un outil : {unknown}")
    for h in report.hypotheses:
        missing = [x for x in h.supported_by if x not in fact_ids]
        if missing:
            errors.append(f"{h.id} s'appuie sur des faits inexistants : {missing}")
    for r in report.recommendations:
        missing = [x for x in r.addresses if x not in hyp_ids and x not in fact_ids]
        if missing:
            errors.append(f"{r.id} répond à des éléments inexistants : {missing}")
        if r.kind == "remediation" and not r.requires_approval:
            errors.append(f"{r.id} est une remédiation sans validation humaine")
    if len(fact_ids) != len(report.facts) or len(hyp_ids) != len(report.hypotheses):
        errors.append("identifiants de faits ou d'hypothèses en double")
    if errors:
        raise GuardrailViolation(" ; ".join(errors))


def _db(path: Path):
    conn = connect(path)
    conn.executescript(SCHEMA)
    return conn


def save_report(db_path: Path, report: Report, tool_calls: list[dict]) -> int:
    conn = _db(db_path)
    status = "PENDING" if report.requires_human_approval else "NOT_REQUIRED"
    cur = conn.execute(
        "INSERT INTO agent_reports (incident_id, agent_name, reasoner, incident_type, severity, facts, hypotheses, "
        "recommendations, tool_calls, requires_human_approval, approval_status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            report.incident_id, report.agent_name, report.reasoner, report.incident_type, report.severity,
            json.dumps([f.model_dump() for f in report.facts], ensure_ascii=False),
            json.dumps([h.model_dump() for h in report.hypotheses], ensure_ascii=False),
            json.dumps([r.model_dump() for r in report.recommendations], ensure_ascii=False),
            json.dumps(tool_calls, ensure_ascii=False), int(report.requires_human_approval), status, _now(),
        ),
    )
    report_id = cur.lastrowid
    if report.incident_id is not None:
        add_event(conn, report.incident_id, "AGENT_REPORT", report.agent_name,
                  f"Rapport R-{report_id:04d} : {len(report.hypotheses)} hypothèse(s), {len(report.recommendations)} recommandation(s), statut {status}")
    conn.commit()
    conn.close()
    return report_id


def get_report(db_path: Path, report_id: int) -> dict:
    conn = _db(db_path)
    row = conn.execute("SELECT * FROM agent_reports WHERE report_id = ?", (report_id,)).fetchone()
    conn.close()
    if row is None:
        raise KeyError(f"Rapport introuvable : R-{report_id:04d}")
    out = dict(row)
    for k in ("facts", "hypotheses", "recommendations", "tool_calls"):
        out[k] = json.loads(out[k])
    return out


def decide(db_path: Path, report_id: int, actor: str, approve: bool, note: str = "") -> None:
    """Validation humaine. N'exécute rien : l'opérateur lance ensuite les actions qu'il retient."""
    report = get_report(db_path, report_id)
    if report["approval_status"] != "PENDING":
        raise ValueError(f"R-{report_id:04d} est {report['approval_status']} : aucune décision attendue")
    if not approve and not note.strip():
        raise ValueError("Un rejet doit être motivé")
    status = "APPROVED" if approve else "REJECTED"
    conn = _db(db_path)
    conn.execute(
        "UPDATE agent_reports SET approval_status = ?, decided_by = ?, decided_at = ?, decision_note = ? WHERE report_id = ?",
        (status, actor, _now(), note.strip() or None, report_id),
    )
    if report["incident_id"] is not None:
        add_event(conn, report["incident_id"], f"REPORT_{status}", actor,
                  f"Rapport R-{report_id:04d} {'validé' if approve else 'rejeté'}" + (f" : {note.strip()}" if note.strip() else ""))
    conn.commit()
    conn.close()
