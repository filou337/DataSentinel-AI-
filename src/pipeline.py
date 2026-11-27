"""Point d'entrée des traitements (orchestrateur local du MVP).

    python -m src.pipeline run                 # ingest_*, silver_*, quality_checks, gold_sales_daily, governance_checks
    python -m src.pipeline run --step ingest --source crm
    python -m src.pipeline runs                # derniers runs enregistrés
    python -m src.pipeline quality             # résultats et score du dernier contrôle qualité
    python -m src.pipeline governance          # KPI et contrôles de gouvernance
    python -m src.pipeline lineage gold.sales_daily   # dépendances amont d'un asset

Chaque étape est un run tracé dans pipeline_runs. Un échec d'ingestion n'arrête pas
l'autre source (comme deux pipelines indépendants), mais Silver/Gold ne tournent
que sur ce qui est disponible en Bronze.
"""

from __future__ import annotations

import argparse
import sys

from src.common.config import Paths, default_paths, load_datasets, load_settings
from src.monitoring.runs import PipelineError, connect, track_run

STEPS = ("ingest", "silver", "quality", "gold", "governance")


def run_pipeline(paths: Paths, steps=STEPS, sources=("erp", "crm"), environment: str = "DEV") -> dict[str, str]:
    """Exécute les étapes demandées. Retourne {pipeline_name: status}."""
    from src.common.spark import get_spark
    from src.governance.checks import run_governance
    from src.ingestion.bronze import ingest_dataset
    from src.quality.engine import run_quality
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
    if "quality" in steps:
        attempt("quality_checks", None, lambda run: run_quality(spark, paths, run))
    if "gold" in steps:
        attempt("gold_sales_daily", None, lambda run: build_sales_daily(spark, paths, run))
    if "governance" in steps:
        attempt("governance_checks", None, lambda run: run_governance(spark, paths, run))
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


def show_quality(paths: Paths) -> None:
    from src.quality.results import latest_results
    from src.quality.score import compute_scores

    results = latest_results(paths.tracking_db)
    if not results:
        print("Aucun contrôle qualité enregistré.")
        return
    print(f"Run {results[0]['run_id']}")
    for r in results:
        flag = "B" if r["blocking"] else " "
        print(f"  {r['status']:<6} {flag} {r['rule_id']:<32} {r['affected_rows']:>5}/{r['rows_checked']:<5} {r['details'] or ''}")
    s = compute_scores(results)
    print(f"Score pondéré {s['weighted_score']} | conformité lignes {s['row_conformity']} | "
          f"règles réussies {s['rules_pass_rate']} % ({s['rules_evaluated']} évaluées, {s['rules_in_error']} en erreur)")
    print("B = règle bloquante (lignes en quarantaine)")


def show_governance(paths: Paths) -> None:
    from src.governance.store import latest_governance

    kpis, checks = latest_governance(paths.tracking_db)
    if not kpis:
        print("Aucun contrôle de gouvernance enregistré.")
        return
    print(f"Run {kpis['run_id']}")
    for k in ("metadata_coverage", "classification_coverage", "ownership_coverage", "lineage_coverage", "governance_compliance"):
        print(f"  {k:<24} {kpis[k]} %")
    failed = [c for c in checks if c["status"] == "FAILED"]
    print(f"{len(checks) - len(failed)}/{len(checks)} contrôles réussis")
    for c in failed:
        print(f"  FAILED {c['check_type']:<26} {c['asset_id']:<24} {c['evidence']}")


def show_lineage(asset_id: str) -> int:
    from src.governance.catalog import load_catalog

    catalog = load_catalog()
    if asset_id not in catalog.assets:
        print(f"Asset inconnu : {asset_id}. Disponibles : {', '.join(sorted(catalog.assets))}")
        return 1

    def walk(node: str, depth: int, via: str = "") -> None:
        print("  " * depth + node + (f"   <- {via}" if via else ""))
        for e in catalog.edges:
            if e.to_asset == node:
                walk(e.from_asset, depth + 1, e.transformation_name)

    walk(asset_id, 0)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m src.pipeline")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_run = sub.add_parser("run", help="exécuter les traitements")
    p_run.add_argument("--step", choices=STEPS, action="append", help="étape(s) à exécuter (défaut : toutes)")
    p_run.add_argument("--source", choices=("erp", "crm"), action="append", help="source(s) (défaut : toutes)")
    sub.add_parser("runs", help="afficher les derniers runs")
    sub.add_parser("quality", help="afficher le dernier contrôle qualité")
    sub.add_parser("governance", help="afficher les KPI et contrôles de gouvernance")
    p_lin = sub.add_parser("lineage", help="afficher les dépendances amont d'un asset")
    p_lin.add_argument("asset_id")
    args = parser.parse_args()

    paths = default_paths()
    if args.cmd == "runs":
        show_runs(paths)
        return 0
    if args.cmd == "quality":
        show_quality(paths)
        return 0
    if args.cmd == "governance":
        show_governance(paths)
        return 0
    if args.cmd == "lineage":
        return show_lineage(args.asset_id)
    env = load_settings().get("environment", "DEV")
    results = run_pipeline(paths, tuple(args.step or STEPS), tuple(args.source or ("erp", "crm")), env)
    for name, status in results.items():
        print(f"{name:<18} {status}")
    return 1 if any(s.startswith("FAILED") for s in results.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
