"""Détection et vérification automatiques des incidents, après chaque exécution.

- DETECT : run en échec, règle qualité critique en échec ou en hausse, fraîcheur hors SLA,
  chute de volume à l'ingestion.
- VERIFY : un incident actif dont la cause n'est plus observée par les runs de
  l'exécution courante passe en RESOLVED. La clôture reste humaine.

Clés de dédoublonnage : RUN_FAILED:<pipeline>, QUALITY:<rule_id>, VOLUME:<pipeline>.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml

from src.common.config import CONFIG_DIR
from src.incidents.store import ACTIVE, db, label, raise_incident, resolve


def load_monitoring_config() -> dict:
    return yaml.safe_load((CONFIG_DIR / "monitoring.yaml").read_text(encoding="utf-8"))


@dataclass
class DetectionReport:
    opened: list[str] = field(default_factory=list)
    repeated: list[str] = field(default_factory=list)
    reopened: list[str] = field(default_factory=list)
    resolved: list[str] = field(default_factory=list)

    def lines(self) -> list[str]:
        names = {"opened": "ouvert", "reopened": "rouvert", "repeated": "toujours actif", "resolved": "résolu"}
        return [f"{ref:<9} {names[k]}" for k in ("opened", "reopened", "repeated", "resolved") for ref in getattr(self, k)]


def _quality_trigger(r, previous, cfg: dict) -> bool:
    if r["status"] != "FAILED" or r["severity"] not in cfg["quality_alert_severities"]:
        return False
    if r["dimension"] == "freshness" or r["affected_rows"] >= cfg["quality_min_affected_rows"]:
        return True
    if previous is not None and r["affected_rows"] > previous["affected_rows"]:
        return (r["affected_rows"] - previous["affected_rows"]) / max(previous["affected_rows"], 1) >= cfg["quality_increase_ratio"]
    return False


def detect(db_path: Path, run_ids: list[str], config: dict | None = None) -> DetectionReport:
    cfg = (config or load_monitoring_config())["incidents"]
    conn = db(db_path)
    report = DetectionReport()
    if not run_ids:
        return report

    placeholders = ",".join("?" * len(run_ids))
    all_runs = conn.execute(
        f"SELECT * FROM pipeline_runs WHERE run_id IN ({placeholders}) ORDER BY start_time", run_ids
    ).fetchall()
    # Relances : seule la dernière tentative de chaque pipeline compte (une panne = une occurrence).
    last = {r["pipeline_name"]: r for r in all_runs}
    runs = [r for r in all_runs if last[r["pipeline_name"]] is r]

    def record(iid: int, action: str) -> None:
        getattr(report, action).append(label(iid))

    observed: set[str] = set()  # clés dont l'état a été évalué par cette exécution
    triggered: set[str] = set()

    for run in runs:
        name = run["pipeline_name"]
        key = f"RUN_FAILED:{name}"
        observed.add(key)
        if run["status"] == "FAILED":
            triggered.add(key)
            first = conn.execute(  # première tentative de la série de relances
                "SELECT MIN(start_time) FROM pipeline_runs WHERE pipeline_name = ? AND start_time <= ? AND status = 'FAILED' "
                "AND start_time > COALESCE((SELECT MAX(start_time) FROM pipeline_runs WHERE pipeline_name = ? "
                "AND status IN ('SUCCESS', 'WARNING') AND start_time < ?), '')",
                (name, run["start_time"], name, run["start_time"]),
            ).fetchone()[0]
            record(*raise_incident(
                conn, dedup_key=key, run_id=run["run_id"], pipeline_name=name,
                category=cfg["error_categories"].get(run["error_code"], "code"), severity=cfg["run_failure_severity"],
                summary=f"{name} en échec ({run['error_code']}) après {run['retry_count']} relance(s) : {run['error_message']}",
                error_code=run["error_code"], occurred_at=first or run["start_time"],
            ))

        if name.startswith("ingest_") and run["status"] != "FAILED":
            key = f"VOLUME:{name}"
            observed.add(key)
            prev = conn.execute(
                "SELECT rows_read FROM pipeline_runs WHERE pipeline_name = ? AND status IN ('SUCCESS', 'WARNING') "
                "AND start_time < ? ORDER BY start_time DESC LIMIT 1",
                (name, run["start_time"]),
            ).fetchone()
            if prev and prev["rows_read"] and run["rows_read"] < prev["rows_read"] * (1 - cfg["volume_drop_ratio"]):
                triggered.add(key)
                drop = 100 * (1 - run["rows_read"] / prev["rows_read"])
                record(*raise_incident(
                    conn, dedup_key=key, run_id=run["run_id"], pipeline_name=name, category="source",
                    severity=cfg["volume_severity"],
                    summary=f"Volume {name} : {run['rows_read']} lignes lues contre {prev['rows_read']} au run précédent (-{drop:.0f} %)",
                    error_code="VOLUME_DROP", occurred_at=run["start_time"],
                ))

        if name == "quality_checks" and run["status"] != "FAILED":
            results = conn.execute("SELECT * FROM quality_results WHERE run_id = ?", (run["run_id"],)).fetchall()
            for r in results:
                key = f"QUALITY:{r['rule_id']}"
                if r["status"] == "ERROR":
                    continue  # non évaluée : on ne conclut ni à un incident ni à une résolution
                observed.add(key)
                previous = conn.execute(
                    "SELECT affected_rows FROM quality_results WHERE rule_id = ? AND result_id < ? AND status != 'ERROR' "
                    "ORDER BY result_id DESC LIMIT 1",
                    (r["rule_id"], r["result_id"]),
                ).fetchone()
                if not _quality_trigger(r, previous, cfg):
                    continue
                triggered.add(key)
                what = r["details"] or f"{r['affected_rows']}/{r['rows_checked']} lignes en échec ({r['dataset']}.{r['column_name']})"
                record(*raise_incident(
                    conn, dedup_key=key, run_id=run["run_id"], pipeline_name=name,
                    category="source" if r["dimension"] == "freshness" else "data", severity=r["severity"],
                    summary=f"{r['rule_id']} : {what}", error_code="QUALITY_RULE_FAILED", occurred_at=run["start_time"],
                ))

    # VERIFY : la cause d'un incident actif n'est plus observée -> RESOLVED.
    last_run = runs[-1]["run_id"]
    for inc in conn.execute(f"SELECT * FROM incidents WHERE status IN {ACTIVE} AND status != 'RESOLVED'").fetchall():
        key = inc["dedup_key"]
        if key in observed and key not in triggered:
            resolve(conn, inc["incident_id"], last_run, f"Vérifié : {key.split(':', 1)[1]} de nouveau conforme")
            report.resolved.append(label(inc["incident_id"]))

    conn.commit()
    conn.close()
    return report
