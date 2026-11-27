"""Orchestrateur local du MVP : enchaîne les étapes, relance, détecte les incidents.

Chaque étape est un run tracé dans pipeline_runs. Un échec d'ingestion n'arrête pas
l'autre source (comme deux pipelines indépendants), mais Silver/Gold ne tournent
que sur ce qui est disponible en Bronze. Après l'exécution, la détection ouvre ou
résout les incidents (src/incidents/detection.py).

La ligne de commande est dans src/cli.py (`python -m src.pipeline` y renvoie).
"""

from __future__ import annotations

import os
import time

from src.common.config import Paths, load_datasets
from src.incidents.detection import DetectionReport, detect, load_monitoring_config
from src.incidents.store import IncidentError, add_event, db, get, label
from src.monitoring.runs import PipelineError, track_run

STEPS = ("ingest", "silver", "quality", "gold", "governance")
SOURCES = ("erp", "crm")
# Étape de reprise selon le pipeline en cause.
PIPELINE_STEP = {"ingest": "ingest", "silver": "silver", "quality_checks": "quality",
                 "gold_sales_daily": "gold", "governance_checks": "governance"}


class ExecutionResult(dict):
    """{pipeline_name: statut} enrichi des identifiants de runs et du rapport d'incidents."""

    def __init__(self):
        super().__init__()
        self.run_ids: list[str] = []
        self.incidents = DetectionReport()


def _retry_policy(retry: dict | None) -> dict:
    policy = dict(retry or load_monitoring_config()["retry"])
    override = os.environ.get("DATASENTINEL_RETRY_DELAY_SECONDS")  # tests : pas d'attente
    if override is not None:
        policy["delay_seconds"] = float(override)
    return policy


def run_pipeline(paths: Paths, steps=STEPS, sources=SOURCES, environment: str = "DEV",
                 retry: dict | None = None, detect_incidents: bool = True) -> ExecutionResult:
    """Exécute les étapes demandées, puis détecte/vérifie les incidents."""
    from src.common.spark import get_spark
    from src.governance.checks import run_governance
    from src.ingestion.bronze import ingest_dataset
    from src.quality.engine import run_quality
    from src.transformations.gold import build_sales_daily
    from src.transformations.silver import build_dataset

    spark = get_spark()
    policy = _retry_policy(retry)
    result = ExecutionResult()
    log_file = paths.logs / "pipeline.jsonl"

    def attempt(name: str, source: str | None, fn) -> None:
        for n in range(policy["max_retries"] + 1):
            try:
                with track_run(paths.tracking_db, name, source, environment, retry_count=n, log_file=log_file) as run:
                    result.run_ids.append(run.run_id)
                    fn(run)
                result[name] = "WARNING" if run.warning else "OK"
                return
            except PipelineError as e:
                result[name] = f"FAILED ({e.error_code})"
                if e.error_code not in policy["retryable_error_codes"] or n == policy["max_retries"]:
                    return
                time.sleep(policy["delay_seconds"])

    if "ingest" in steps:
        for src in sources:
            specs = load_datasets(src)
            attempt(f"ingest_{src}", src.upper(), lambda run, specs=specs: [ingest_dataset(spark, s, paths, run) for s in specs])
    if "silver" in steps:
        for src in sources:
            specs = load_datasets(src)
            attempt(f"silver_{src}", src.upper(), lambda run, specs=specs: [build_dataset(spark, s, paths, run) for s in specs])
    if "quality" in steps:
        attempt("quality_checks", None, lambda run: run_quality(spark, paths, run))
    if "gold" in steps:
        attempt("gold_sales_daily", None, lambda run: build_sales_daily(spark, paths, run))
    if "governance" in steps:
        attempt("governance_checks", None, lambda run: run_governance(spark, paths, run))

    if detect_incidents:
        result.incidents = detect(paths.tracking_db, result.run_ids)
    return result


def rerun_incident(paths: Paths, ref: str, actor: str, environment: str = "DEV", retry: dict | None = None) -> ExecutionResult:
    """RESTORE : relance validée par un opérateur, depuis l'étape en cause jusqu'à la fin.

    Les étapes aval sont rejouées pour vérifier volumes et qualité après reprise.
    """
    conn = db(paths.tracking_db)
    inc = get(conn, ref)
    if inc["status"] == "CLOSED":
        raise IncidentError(f"{label(inc['incident_id'])} est clôturé : rien à relancer")
    pipeline = inc["pipeline_name"] or ""
    step = PIPELINE_STEP.get(pipeline.split("_")[0]) or PIPELINE_STEP.get(pipeline, "ingest")
    if inc["dedup_key"].startswith(("QUALITY:", "VOLUME:")):
        step = "ingest"  # une anomalie de données se corrige à la source : on rejoue tout
    source = pipeline.split("_")[1] if pipeline.startswith(("ingest_", "silver_")) else None
    steps = STEPS[STEPS.index(step):]
    sources = (source,) if source and step in ("ingest", "silver") else SOURCES
    add_event(conn, inc["incident_id"], "RERUN_APPROVED", actor, f"Relance validée : étapes {', '.join(steps)} ; sources {', '.join(sources)}")
    conn.commit()
    conn.close()

    result = run_pipeline(paths, steps, sources, environment, retry)

    conn = db(paths.tracking_db)
    summary = ", ".join(f"{k}={v}" for k, v in result.items())
    add_event(conn, inc["incident_id"], "RERUN_COMPLETED", actor, f"Relance terminée : {summary}", result.run_ids[-1] if result.run_ids else None)
    conn.commit()
    conn.close()
    return result


if __name__ == "__main__":
    import sys

    from src.cli import main

    sys.exit(main())
