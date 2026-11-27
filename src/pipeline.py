"""Point d'entrée des traitements (orchestrateur local du MVP).

    python -m src.pipeline run                 # ingest_erp, ingest_crm, silver_build, gold_build
    python -m src.pipeline run --step ingest --source crm
    python -m src.pipeline runs                # derniers runs enregistrés

Chaque étape est un run tracé dans pipeline_runs. Un échec d'ingestion n'arrête pas
l'autre source (comme deux pipelines indépendants), mais Silver/Gold ne tournent
que sur ce qui est disponible en Bronze.
"""

from __future__ import annotations

import argparse
import sys

from src.common.config import Paths, default_paths, load_datasets, load_settings
from src.monitoring.runs import PipelineError, connect, track_run

STEPS = ("ingest", "silver", "gold")


def run_pipeline(paths: Paths, steps=STEPS, sources=("erp", "crm"), environment: str = "DEV") -> dict[str, str]:
    """Exécute les étapes demandées. Retourne {pipeline_name: status}."""
    from src.common.spark import get_spark
    from src.ingestion.bronze import ingest_dataset
    from src.transformations.gold import build_sales_daily
    from src.transformations.silver import build_dataset

    spark = get_spark()
    results: dict[str, str] = {}

    def attempt(name: str, source: str | None, fn) -> None:
        try:
            with track_run(paths.tracking_db, name, source, environment) as run:
                fn(run)
            results[name] = "WARNING" if run.warning else "OK"
        except PipelineError as e:
            results[name] = f"FAILED ({e.error_code})"

    if "ingest" in steps:
        for src in sources:
            specs = load_datasets(src)
            attempt(f"ingest_{src}", src.upper(), lambda run, specs=specs: [ingest_dataset(spark, s, paths, run) for s in specs])
    if "silver" in steps:
        for src in sources:
            specs = load_datasets(src)
            attempt(f"silver_{src}", src.upper(), lambda run, specs=specs: [build_dataset(spark, s, paths, run) for s in specs])
    if "gold" in steps:
        attempt("gold_sales_daily", None, lambda run: build_sales_daily(spark, paths, run))
    return results


def show_runs(paths: Paths, limit: int = 15) -> None:
    conn = connect(paths.tracking_db)
    rows = conn.execute(
        "SELECT run_id, pipeline_name, status, rows_read, rows_written, error_code FROM pipeline_runs "
        "ORDER BY start_time DESC LIMIT ?",
        (limit,),
    ).fetchall()
    for r in rows:
        print(f"{r['run_id']}  {r['pipeline_name']:<18} {r['status']:<8} lu={r['rows_read']:<6} écrit={r['rows_written']:<6} {r['error_code'] or ''}")


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m src.pipeline")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_run = sub.add_parser("run", help="exécuter les traitements")
    p_run.add_argument("--step", choices=STEPS, action="append", help="étape(s) à exécuter (défaut : toutes)")
    p_run.add_argument("--source", choices=("erp", "crm"), action="append", help="source(s) (défaut : toutes)")
    sub.add_parser("runs", help="afficher les derniers runs")
    args = parser.parse_args()

    paths = default_paths()
    if args.cmd == "runs":
        show_runs(paths)
        return 0
    env = load_settings().get("environment", "DEV")
    results = run_pipeline(paths, tuple(args.step or STEPS), tuple(args.source or ("erp", "crm")), env)
    for name, status in results.items():
        print(f"{name:<18} {status}")
    return 1 if any(s.startswith("FAILED") for s in results.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
