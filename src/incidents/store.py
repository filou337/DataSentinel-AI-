"""Incidents et journal d'événements (SQLite).

Cycle (cahier, section 7) : DETECT -> QUALIFY -> INVESTIGATE -> RESTORE -> VERIFY -> DOCUMENT
Statuts :                    OPEN  -> ACKNOWLEDGED ----------------------> RESOLVED -> CLOSED
- OPEN : ouvert automatiquement par la détection.
- ACKNOWLEDGED : pris en charge par un opérateur (qualification).
- RESOLVED : vérifié automatiquement par un run sain après correction ou relance.
- CLOSED : documenté par un humain (cause racine obligatoire).
Un incident RESOLVED qui se reproduit est rouvert ; un incident CLOSED ne l'est jamais
(une nouvelle occurrence ouvre un nouvel incident).
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from src.monitoring.runs import _now, connect

SCHEMA = """
CREATE TABLE IF NOT EXISTS incidents (
    incident_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key        TEXT NOT NULL,
    run_id           TEXT NOT NULL,
    pipeline_name    TEXT,
    category         TEXT NOT NULL,
    severity         TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED', 'CLOSED')),
    summary          TEXT NOT NULL,
    error_code       TEXT,
    root_cause       TEXT,
    resolution       TEXT,
    occurrence_count INTEGER NOT NULL DEFAULT 1,
    occurred_at      TEXT NOT NULL,
    opened_at        TEXT NOT NULL,
    acknowledged_at  TEXT,
    resolved_at      TEXT,
    closed_at        TEXT,
    closed_by        TEXT
);
CREATE TABLE IF NOT EXISTS incident_events (
    event_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    incident_id  INTEGER NOT NULL REFERENCES incidents(incident_id),
    timestamp    TEXT NOT NULL,
    event_type   TEXT NOT NULL,
    actor        TEXT NOT NULL,
    message      TEXT NOT NULL,
    run_id       TEXT
);
"""
ACTIVE = ("OPEN", "ACKNOWLEDGED", "RESOLVED")


class IncidentError(Exception):
    pass


def db(path: Path) -> sqlite3.Connection:
    conn = connect(path)
    conn.executescript(SCHEMA)
    return conn


def label(incident_id: int) -> str:
    return f"INC-{incident_id:04d}"


def parse_id(ref: str | int) -> int:
    try:
        return int(str(ref).upper().removeprefix("INC-"))
    except ValueError:
        raise IncidentError(f"Identifiant d'incident invalide : {ref}") from None


def add_event(conn, incident_id: int, event_type: str, actor: str, message: str, run_id: str | None = None) -> None:
    conn.execute(
        "INSERT INTO incident_events (incident_id, timestamp, event_type, actor, message, run_id) VALUES (?, ?, ?, ?, ?, ?)",
        (incident_id, _now(), event_type, actor, message, run_id),
    )


def find_active(conn, dedup_key: str) -> sqlite3.Row | None:
    return conn.execute(
        f"SELECT * FROM incidents WHERE dedup_key = ? AND status IN {ACTIVE} ORDER BY incident_id DESC LIMIT 1", (dedup_key,)
    ).fetchone()


def raise_incident(conn, *, dedup_key: str, run_id: str, pipeline_name: str | None, category: str, severity: str,
                   summary: str, error_code: str | None, occurred_at: str) -> tuple[int, str]:
    """Ouvre un incident, ou rattache l'occurrence à l'incident actif de même clé.

    Retourne (incident_id, action) avec action dans opened | repeated | reopened.
    """
    current = find_active(conn, dedup_key)
    if current is None:
        cur = conn.execute(
            "INSERT INTO incidents (dedup_key, run_id, pipeline_name, category, severity, status, summary, error_code, "
            "occurred_at, opened_at) VALUES (?, ?, ?, ?, ?, 'OPEN', ?, ?, ?, ?)",
            (dedup_key, run_id, pipeline_name, category, severity, summary, error_code, occurred_at, _now()),
        )
        add_event(conn, cur.lastrowid, "DETECTED", "system", summary, run_id)
        return cur.lastrowid, "opened"

    iid = current["incident_id"]
    conn.execute(
        "UPDATE incidents SET occurrence_count = occurrence_count + 1, run_id = ?, summary = ? WHERE incident_id = ?",
        (run_id, summary, iid),
    )
    if current["status"] == "RESOLVED":
        conn.execute("UPDATE incidents SET status = 'OPEN', resolved_at = NULL WHERE incident_id = ?", (iid,))
        add_event(conn, iid, "REOPENED", "system", f"Le problème est réapparu : {summary}", run_id)
        return iid, "reopened"
    add_event(conn, iid, "RECURRED", "system", f"Toujours présent : {summary}", run_id)
    return iid, "repeated"


def resolve(conn, incident_id: int, run_id: str, message: str) -> None:
    conn.execute("UPDATE incidents SET status = 'RESOLVED', resolved_at = ? WHERE incident_id = ?", (_now(), incident_id))
    add_event(conn, incident_id, "RESOLVED", "system", message, run_id)


def get(conn, ref: str | int) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM incidents WHERE incident_id = ?", (parse_id(ref),)).fetchone()
    if row is None:
        raise IncidentError(f"Incident introuvable : {ref}")
    return row


def acknowledge(conn, ref: str | int, actor: str, note: str = "", severity: str | None = None) -> None:
    inc = get(conn, ref)
    if inc["status"] != "OPEN":
        raise IncidentError(f"{label(inc['incident_id'])} est {inc['status']} : seul un incident OPEN peut être pris en charge")
    conn.execute(
        "UPDATE incidents SET status = 'ACKNOWLEDGED', acknowledged_at = ?, severity = COALESCE(?, severity) WHERE incident_id = ?",
        (_now(), severity, inc["incident_id"]),
    )
    msg = f"Pris en charge par {actor}" + (f", sévérité requalifiée en {severity}" if severity else "") + (f" : {note}" if note else "")
    add_event(conn, inc["incident_id"], "ACKNOWLEDGED", actor, msg)
    conn.commit()


def close(conn, ref: str | int, actor: str, root_cause: str, resolution: str = "") -> None:
    inc = get(conn, ref)
    if inc["status"] == "CLOSED":
        raise IncidentError(f"{label(inc['incident_id'])} est déjà clôturé")
    if not root_cause.strip():
        raise IncidentError("La cause racine est obligatoire pour clôturer un incident")
    conn.execute(
        "UPDATE incidents SET status = 'CLOSED', closed_at = ?, closed_by = ?, root_cause = ?, resolution = ? WHERE incident_id = ?",
        (_now(), actor, root_cause.strip(), resolution.strip() or None, inc["incident_id"]),
    )
    note = "" if inc["status"] == "RESOLVED" else f" (clôturé depuis {inc['status']}, sans vérification automatique)"
    add_event(conn, inc["incident_id"], "CLOSED", actor, f"Cause racine : {root_cause.strip()}{note}")
    conn.commit()


def list_incidents(conn, include_closed: bool = False) -> list[sqlite3.Row]:
    where = "" if include_closed else "WHERE status != 'CLOSED'"
    return conn.execute(f"SELECT * FROM incidents {where} ORDER BY incident_id DESC").fetchall()


def events(conn, ref: str | int) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM incident_events WHERE incident_id = ? ORDER BY event_id", (parse_id(ref),)).fetchall()
