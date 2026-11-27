"""Indicateurs opérationnels (cahier, section 7) calculés depuis SQLite, sans Spark."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from src.incidents.store import db


def _ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _avg(values: list[float]) -> float | None:
    return round(sum(values) / len(values), 2) if values else None


def compute_ops_metrics(db_path: Path, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    conn = db(db_path)
    runs = conn.execute("SELECT * FROM pipeline_runs WHERE status != 'RUNNING'").fetchall()
    incidents = conn.execute("SELECT * FROM incidents").fetchall()

    ok = [r for r in runs if r["status"] in ("SUCCESS", "WARNING")]
    per_pipeline = {}
    for name in sorted({r["pipeline_name"] for r in runs}):
        mine = [r for r in runs if r["pipeline_name"] == name]
        last = max(mine, key=lambda r: r["start_time"])
        last_ok = max((r for r in mine if r["status"] in ("SUCCESS", "WARNING")), key=lambda r: r["start_time"], default=None)
        per_pipeline[name] = {
            "runs": len(mine),
            "success_rate": round(100 * sum(r["status"] in ("SUCCESS", "WARNING") for r in mine) / len(mine), 2),
            "last_status": last["status"],
            "last_duration_s": round((_ts(last["end_time"]) - _ts(last["start_time"])).total_seconds(), 1),
            "last_rows_read": last["rows_read"],
            "last_rows_written": last["rows_written"],
            # Retard depuis le dernier run réussi (fraîcheur d'exécution du pipeline).
            "hours_since_last_success": round((now - _ts(last_ok["end_time"])).total_seconds() / 3600, 2) if last_ok else None,
        }

    resolved = [i for i in incidents if i["resolved_at"]]
    backlog = [i for i in incidents if i["status"] != "CLOSED"]
    by_severity: dict[str, dict] = {}
    for i in backlog:
        b = by_severity.setdefault(i["severity"], {"count": 0, "oldest_hours": 0.0})
        b["count"] += 1
        b["oldest_hours"] = max(b["oldest_hours"], round((now - _ts(i["opened_at"])).total_seconds() / 3600, 2))

    quarantined = conn.execute(
        "SELECT COALESCE(SUM(affected_rows), 0) FROM quality_results WHERE blocking = 1 AND status = 'FAILED' "
        "AND run_id = (SELECT run_id FROM quality_results ORDER BY result_id DESC LIMIT 1)"
    ).fetchone()[0] if conn.execute("SELECT name FROM sqlite_master WHERE name = 'quality_results'").fetchone() else 0
    conn.close()

    return {
        "pipeline_success_rate": round(100 * len(ok) / len(runs), 2) if runs else None,
        "runs_total": len(runs),
        "mttd_minutes": _avg([(_ts(i["opened_at"]) - _ts(i["occurred_at"])).total_seconds() / 60 for i in incidents]),
        "mttr_hours": _avg([(_ts(i["resolved_at"]) - _ts(i["opened_at"])).total_seconds() / 3600 for i in resolved]),
        "incidents_total": len(incidents),
        "incident_backlog": by_severity,
        "rows_rejected_last_quality": quarantined,
        "pipelines": per_pipeline,
    }
