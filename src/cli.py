"""Ligne de commande DataSentinel.

    python -m src.pipeline run [--step ingest] [--source crm]   # exécution + détection d'incidents
    python -m src.pipeline runs                                 # derniers runs
    python -m src.pipeline logs <run_id>                        # logs d'un run
    python -m src.pipeline quality | governance                 # derniers contrôles
    python -m src.pipeline lineage gold.sales_daily             # dépendances amont
    python -m src.pipeline ops                                  # indicateurs DataOps
    python -m src.pipeline incidents [--all]                    # incidents actifs (ou tous)
    python -m src.pipeline incident INC-0001                    # détail + chronologie
    python -m src.pipeline ack INC-0001 --by alice [--note ..] [--severity ..]
    python -m src.pipeline rerun INC-0001 --by alice            # relance validée
    python -m src.pipeline close INC-0001 --by alice --root-cause "..." [--resolution ..]
"""

from __future__ import annotations

import argparse

from src.common.config import Paths, default_paths, load_settings
from src.incidents import store
from src.monitoring.runs import connect
from src.pipeline import SOURCES, STEPS, ExecutionResult, rerun_incident, run_pipeline


def print_execution(result: ExecutionResult) -> int:
    for name, status in result.items():
        print(f"{name:<18} {status}")
    lines = result.incidents.lines()
    if lines:
        print("Incidents :")
        for line in lines:
            print(f"  {line}")
    return 1 if any(s.startswith("FAILED") for s in result.values()) else 0


def show_runs(paths: Paths, limit: int = 15) -> None:
    conn = connect(paths.tracking_db)
    rows = conn.execute(
        "SELECT run_id, pipeline_name, status, rows_read, rows_written, error_code, retry_count FROM pipeline_runs "
        "ORDER BY start_time DESC LIMIT ?",
        (limit,),
    ).fetchall()
    for r in rows:
        retry = f"relance {r['retry_count']}" if r["retry_count"] else ""
        print(f"{r['run_id']}  {r['pipeline_name']:<18} {r['status']:<8} lu={r['rows_read']:<6} écrit={r['rows_written']:<6} "
              f"{r['error_code'] or ''} {retry}")


def show_logs(paths: Paths, run_id: str) -> int:
    conn = connect(paths.tracking_db)
    rows = conn.execute("SELECT * FROM pipeline_logs WHERE run_id = ? ORDER BY log_id", (run_id,)).fetchall()
    if not rows:
        print(f"Aucun log pour {run_id}")
        return 1
    for r in rows:
        print(f"{r['timestamp']}  {r['level']:<7} {r['error_code'] or '':<22} {r['message']}")
    return 0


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


def show_ops(paths: Paths) -> None:
    from src.monitoring.metrics import compute_ops_metrics

    m = compute_ops_metrics(paths.tracking_db)
    print(f"Taux de succès des runs : {m['pipeline_success_rate']} % ({m['runs_total']} runs)")
    print(f"MTTD : {m['mttd_minutes']} min | MTTR : {m['mttr_hours']} h | incidents : {m['incidents_total']}")
    backlog = ", ".join(f"{s} {b['count']} (le plus ancien {b['oldest_hours']} h)" for s, b in sorted(m["incident_backlog"].items())) or "aucun"
    print(f"Backlog : {backlog}")
    print(f"Lignes rejetées au dernier contrôle (règles bloquantes) : {m['rows_rejected_last_quality']}")
    print(f"{'pipeline':<18} {'succès %':>8} {'dernier':<8} {'durée s':>7} {'lu':>6} {'écrit':>6} {'h depuis succès':>15}")
    for name, p in m["pipelines"].items():
        print(f"{name:<18} {p['success_rate']:>8} {p['last_status']:<8} {p['last_duration_s']:>7} {p['last_rows_read']:>6} "
              f"{p['last_rows_written']:>6} {p['hours_since_last_success'] if p['hours_since_last_success'] is not None else '-':>15}")


def show_incidents(paths: Paths, include_closed: bool) -> None:
    conn = store.db(paths.tracking_db)
    rows = store.list_incidents(conn, include_closed)
    if not rows:
        print("Aucun incident" + ("" if include_closed else " actif"))
    for i in rows:
        print(f"{store.label(i['incident_id'])}  {i['status']:<12} {i['severity']:<8} {i['category']:<13} x{i['occurrence_count']:<3} {i['summary'][:90]}")


def show_incident(paths: Paths, ref: str) -> None:
    conn = store.db(paths.tracking_db)
    i = store.get(conn, ref)
    print(f"{store.label(i['incident_id'])} [{i['status']}] {i['severity']} / {i['category']}")
    print(f"  {i['summary']}")
    print(f"  pipeline {i['pipeline_name']} | dernier run {i['run_id']} | occurrences {i['occurrence_count']}")
    print(f"  survenu {i['occurred_at']} | ouvert {i['opened_at']} | résolu {i['resolved_at'] or '-'} | clôturé {i['closed_at'] or '-'}")
    if i["root_cause"]:
        print(f"  cause racine : {i['root_cause']}")
    if i["resolution"]:
        print(f"  résolution : {i['resolution']}")
    print("Chronologie :")
    for e in store.events(conn, ref):
        print(f"  {e['timestamp']}  {e['event_type']:<16} {e['actor']:<10} {e['message']}")
    errors = connect(paths.tracking_db).execute(
        "SELECT level, error_code, message FROM pipeline_logs WHERE run_id = ? AND level != 'INFO' ORDER BY log_id", (i["run_id"],)
    ).fetchall()
    if errors:
        print("Logs du dernier run (hors INFO) :")
        for r in errors:
            print(f"  {r['level']:<7} {r['error_code'] or '':<22} {r['message']}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.pipeline", description="DataSentinel AI")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run", help="exécuter les traitements puis détecter les incidents")
    p.add_argument("--step", choices=STEPS, action="append", help="étape(s) à exécuter (défaut : toutes)")
    p.add_argument("--source", choices=SOURCES, action="append", help="source(s) (défaut : toutes)")
    sub.add_parser("runs", help="derniers runs")
    p = sub.add_parser("logs", help="logs d'un run")
    p.add_argument("run_id")
    sub.add_parser("quality", help="dernier contrôle qualité")
    sub.add_parser("governance", help="KPI et contrôles de gouvernance")
    p = sub.add_parser("lineage", help="dépendances amont d'un asset")
    p.add_argument("asset_id")
    sub.add_parser("ops", help="indicateurs DataOps")
    p = sub.add_parser("incidents", help="incidents actifs")
    p.add_argument("--all", action="store_true", help="inclure les incidents clôturés")
    p = sub.add_parser("incident", help="détail d'un incident")
    p.add_argument("ref")
    p = sub.add_parser("ack", help="prendre en charge un incident")
    p.add_argument("ref")
    p.add_argument("--by", required=True)
    p.add_argument("--note", default="")
    p.add_argument("--severity", choices=("LOW", "MEDIUM", "HIGH", "CRITICAL"))
    p = sub.add_parser("rerun", help="relancer les traitements liés à un incident (validation opérateur)")
    p.add_argument("ref")
    p.add_argument("--by", required=True)
    p = sub.add_parser("close", help="clôturer un incident (cause racine obligatoire)")
    p.add_argument("ref")
    p.add_argument("--by", required=True)
    p.add_argument("--root-cause", required=True)
    p.add_argument("--resolution", default="")
    args = parser.parse_args(argv)

    paths = default_paths()
    env = load_settings().get("environment", "DEV")
    try:
        if args.cmd == "run":
            return print_execution(run_pipeline(paths, tuple(args.step or STEPS), tuple(args.source or SOURCES), env))
        if args.cmd == "runs":
            show_runs(paths)
        elif args.cmd == "logs":
            return show_logs(paths, args.run_id)
        elif args.cmd == "quality":
            show_quality(paths)
        elif args.cmd == "governance":
            show_governance(paths)
        elif args.cmd == "lineage":
            return show_lineage(args.asset_id)
        elif args.cmd == "ops":
            show_ops(paths)
        elif args.cmd == "incidents":
            show_incidents(paths, args.all)
        elif args.cmd == "incident":
            show_incident(paths, args.ref)
        elif args.cmd == "ack":
            store.acknowledge(store.db(paths.tracking_db), args.ref, args.by, args.note, args.severity)
            print(f"{args.ref} pris en charge par {args.by}")
        elif args.cmd == "rerun":
            return print_execution(rerun_incident(paths, args.ref, args.by, env))
        elif args.cmd == "close":
            store.close(store.db(paths.tracking_db), args.ref, args.by, args.root_cause, args.resolution)
            print(f"{args.ref} clôturé")
    except store.IncidentError as e:
        print(f"Erreur : {e}")
        return 2
    return 0
