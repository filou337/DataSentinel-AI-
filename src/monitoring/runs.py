"""Suivi des exécutions (pipeline_runs) et logs techniques (pipeline_logs).

Stocké dans SQLite plutôt qu'en Delta : ces tables sont petites, écrites souvent,
et lues par Streamlit sans démarrer Spark.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id         TEXT PRIMARY KEY,
    pipeline_name  TEXT NOT NULL,
    source_system  TEXT,
    environment    TEXT NOT NULL,
    start_time     TEXT NOT NULL,
    end_time       TEXT,
    status         TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'WARNING', 'FAILED')),
    rows_read      INTEGER DEFAULT 0,
    rows_written   INTEGER DEFAULT 0,
    error_code     TEXT,
    error_message  TEXT,
    retry_count    INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS pipeline_logs (
    log_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id      TEXT NOT NULL REFERENCES pipeline_runs(run_id),
    timestamp   TEXT NOT NULL,
    level       TEXT NOT NULL,
    error_code  TEXT,
    message     TEXT NOT NULL
);
"""


class PipelineError(Exception):
    """Erreur métier/technique attendue, avec un code exploitable par le monitoring."""

    def __init__(self, error_code: str, message: str):
        super().__init__(message)
        self.error_code = error_code


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


@dataclass
class Run:
    run_id: str
    pipeline_name: str
    conn: sqlite3.Connection
    rows_read: int = 0
    rows_written: int = 0
    warning: bool = False
    log_file: Path | None = None  # copie JSON Lines des logs, pour un outil externe (ELK, Azure Monitor...)

    def log(self, level: str, message: str, error_code: str | None = None) -> None:
        if level == "WARNING":
            self.warning = True
        ts = _now()
        self.conn.execute(
            "INSERT INTO pipeline_logs (run_id, timestamp, level, error_code, message) VALUES (?, ?, ?, ?, ?)",
            (self.run_id, ts, level, error_code, message),
        )
        self.conn.commit()
        if self.log_file:
            self.log_file.parent.mkdir(parents=True, exist_ok=True)
            record = {"timestamp": ts, "run_id": self.run_id, "pipeline": self.pipeline_name, "level": level,
                      "error_code": error_code, "message": message}
            with self.log_file.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")


@contextmanager
def track_run(db_path: Path, pipeline_name: str, source_system: str | None = None, environment: str = "DEV",
              retry_count: int = 0, log_file: Path | None = None):
    """Enregistre le run en RUNNING, puis SUCCESS / WARNING / FAILED à la sortie.

    Les exceptions sont journalisées puis relancées : l'appelant décide de la suite.
    """
    conn = connect(db_path)
    run_id = f"run_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}"
    conn.execute(
        "INSERT INTO pipeline_runs (run_id, pipeline_name, source_system, environment, start_time, status, retry_count) "
        "VALUES (?, ?, ?, ?, ?, 'RUNNING', ?)",
        (run_id, pipeline_name, source_system, environment, _now(), retry_count),
    )
    conn.commit()
    run = Run(run_id, pipeline_name, conn, log_file=log_file)
    run.log("INFO", f"Démarrage de {pipeline_name}" + (f" (relance n°{retry_count})" if retry_count else ""))
    status, code, msg = "SUCCESS", None, None
    try:
        yield run
        if run.warning:
            status = "WARNING"
    except PipelineError as e:
        status, code, msg = "FAILED", e.error_code, str(e)
        raise
    except Exception as e:  # erreur imprévue : on garde le type, pas la trace complète
        status, code, msg = "FAILED", "UNEXPECTED_ERROR", f"{type(e).__name__}: {e}"[:500]
        raise
    finally:
        if code:
            run.log("ERROR", msg, code)
        run.log("INFO", f"Fin de {pipeline_name} : {status}")
        conn.execute(
            "UPDATE pipeline_runs SET end_time = ?, status = ?, rows_read = ?, rows_written = ?, "
            "error_code = ?, error_message = ? WHERE run_id = ?",
            (_now(), status, run.rows_read, run.rows_written, code, msg, run_id),
        )
        conn.commit()
        conn.close()
