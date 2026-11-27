"""Workflow d'investigation orchestré par LangGraph (cahier, section 8).

    load_context ──┬── (incident qualité) ── quality_agent ──┐
                   └── (incident de run) ────────────────────┴── investigation_agent
                       ── recommendation_agent ── guardrail ── persist (PENDING : validation humaine)

- Les agents n'utilisent que les outils de src/agents/tools.py (lecture seule).
- Chaque fait cite les sources renvoyées par les outils ; le garde-fou le vérifie.
- Le rapport est enregistré en attente de validation : aucun agent n'agit sur les
  données, les traitements ou le statut de l'incident.
"""

from __future__ import annotations

from pathlib import Path
from typing import TypedDict

from langgraph.graph import END, START, StateGraph

from src.agents.reasoning import REASONER_NAME, Evidence, reason
from src.agents.report import Fact, Hypothesis, Recommendation, Report, save_report, validate
from src.agents.tools import Toolbox
from src.incidents.store import label

AGENT_NAME = "incident_investigation"


class State(TypedDict, total=False):
    incident_id: int
    toolbox: Toolbox
    persist: bool
    incident: dict
    quality_results: list[dict]
    facts: list[Fact]
    evidence: Evidence
    hypotheses: list[Hypothesis]
    recommendations: list[Recommendation]
    report: Report
    report_id: int | None
    trace: list[str]


def _fact(state: State, key: str, statement: str, sources: list[str]) -> None:
    fid = f"F{len(state['facts']) + 1}"
    state["facts"].append(Fact(id=fid, statement=statement, sources=sources))
    state["evidence"].facts[key] = fid


def _source_of(dataset: str) -> str:
    return dataset.split("_", 1)[0].upper()


# ---------------- nœuds ----------------

def load_context(state: State) -> State:
    tb, ev = state["toolbox"], Evidence()
    state.update(facts=[], evidence=ev, trace=["load_context"])
    inc = tb.call("get_incident", incident_id=state["incident_id"])
    run = tb.call("get_pipeline_run", run_id=inc["run_id"])
    ev.ctx.update(incident_label=label(inc["incident_id"]), error_code=inc["error_code"], pipeline=inc["pipeline_name"],
                  dedup_key=inc["dedup_key"])
    _fact(state, "incident",
          f"{label(inc['incident_id'])} ({inc['status']}, {inc['severity']}, catégorie {inc['category']}) ouvert le "
          f"{inc['opened_at']}, {inc['occurrence_count']} occurrence(s) : {inc['summary']}",
          [f"incident:{inc['incident_id']}", f"run:{run['run_id']}"])

    if not inc["dedup_key"].startswith("QUALITY:"):
        logs = tb.call("search_logs", run_id=run["run_id"], min_level="ERROR")
        if logs:
            _fact(state, "error_logs", f"Le run {run['run_id']} a journalisé : " + " | ".join(f"[{l['error_code']}] {l['message']}" for l in logs),
                  [f"log:{l['log_id']}" for l in logs])
    state["incident"] = inc
    return state


def route(state: State) -> str:
    return "quality_agent" if state["incident"]["dedup_key"].startswith("QUALITY:") else "investigation_agent"


def quality_agent(state: State) -> State:
    """Data Quality Agent : interprète le résultat de la règle et son historique."""
    tb, ev, inc = state["toolbox"], state["evidence"], state["incident"]
    state["trace"].append("quality_agent")
    rule_id = inc["dedup_key"].split(":", 1)[1]
    results = tb.call("get_quality_results", run_id=inc["run_id"])
    state["quality_results"] = results
    res = next(r for r in results if r["rule_id"] == rule_id)
    rule = tb.call("get_rule_definition", rule_id=rule_id)
    ev.ctx.update(rule_id=rule_id, dimension=res["dimension"], dataset=res["dataset"], column=res["column_name"],
                  sample_keys=res["sample_keys"], source=_source_of(res["dataset"]))
    _fact(state, "quality_result",
          f"{rule_id} (v{res['rule_version']}, {res['dimension']}, sévérité {res['severity']}"
          f"{', bloquante' if res['blocking'] else ''}) : {res['affected_rows']}/{res['rows_checked']} en échec sur "
          f"{res['dataset']}.{res['column_name']}" + (f" ; {res['details']}" if res["details"] else "")
          + (f" ; exemples : {', '.join(res['sample_keys'][:5])}" if res["sample_keys"] else ""),
          [f"quality_result:{res['result_id']}", f"rule:{rule_id}@v{rule['rule_version']}"])

    if rule["check"]["type"] == "foreign_key":
        ref = rule["check"]["ref_dataset"]
        ev.ctx.update(ref_dataset=ref, ref_source=_source_of(ref))
        _fact(state, "fk_reference", f"La règle exige que {res['dataset']}.{res['column_name']} existe dans "
              f"{ref}.{rule['check']['ref_column']} (source {_source_of(ref)}).", [f"rule:{rule_id}@v{rule['rule_version']}"])

    history = [h for h in tb.call("compare_quality_runs", rule_id=rule_id, limit=6) if h["status"] != "ERROR"]
    current = next(i for i, h in enumerate(history) if h["result_id"] == res["result_id"])
    previous = history[current + 1] if current + 1 < len(history) else None
    if previous is None:
        trend = "new"
    else:
        delta = res["affected_rows"] - previous["affected_rows"]
        trend = "increase" if delta > 0 else "decrease" if delta < 0 else "stable"
    ev.ctx["trend"] = trend
    past = history[current:]
    if res["dimension"] == "freshness":
        n_failed = sum(h["status"] == "FAILED" for h in past)
        statement = f"Historique de {rule_id} : en échec lors de {n_failed} des {len(past)} derniers contrôles."
    else:
        series = " → ".join(str(h["affected_rows"]) for h in reversed(past))
        words = {"new": "premier contrôle connu", "increase": "en hausse", "decrease": "en baisse", "stable": "stable"}
        statement = f"Historique de {rule_id} : {series} lignes en échec ({words[trend]})."
    _fact(state, "trend", statement, [f"quality_result:{h['result_id']}" for h in past])
    return state


def investigation_agent(state: State) -> State:
    """Incident Investigation Agent : remonte les dépendances, l'historique et les incidents liés."""
    tb, ev, inc = state["toolbox"], state["evidence"], state["incident"]
    state["trace"].append("investigation_agent")
    c = ev.ctx

    if "ref_dataset" in c:  # intégrité : le référentiel est-il en retard ou en échec ?
        ref, ref_src = c["ref_dataset"], c["ref_source"]
        for r in state["quality_results"]:
            if r["dataset"] == ref and r["dimension"] == "freshness" and r["status"] == "FAILED":
                _fact(state, "ref_freshness_failed", f"Dans le même contrôle, {r['rule_id']} échoue sur {ref} : {r['details']}.",
                      [f"quality_result:{r['result_id']}"])
        runs = tb.call("get_recent_runs", pipeline_name=f"ingest_{ref_src.lower()}", limit=6)
        failed = [r for r in runs if r["status"] == "FAILED"]
        if failed:
            _fact(state, "ref_ingest_issue", f"{len(failed)} des {len(runs)} derniers runs ingest_{ref_src.lower()} ont échoué "
                  f"(dernier : {failed[0]['start_time']}, {failed[0]['error_code']}).", [f"run:{r['run_id']}" for r in failed])
        edges = tb.call("get_lineage", asset_id=f"quarantine.{c['dataset']}")
        link = [e for e in edges if e["from_asset"] == f"silver.{ref}"]
        if link:
            raw = [e for e in edges if e["to_asset"] == f"bronze.{ref}"]
            _fact(state, "lineage_dependency", f"Le lineage montre que quarantine.{c['dataset']} dépend de silver.{ref} "
                  f"({link[0]['transformation_name']})" + (f", alimenté par {raw[0]['from_asset']}." if raw else "."),
                  [f"lineage:{e['from_asset']}->{e['to_asset']}" for e in link + raw])

    if c.get("dimension") == "freshness":  # retard du référentiel : quels incidents en découlent ?
        ingest = f"ingest_{c['source'].lower()}"
        runs = tb.call("get_recent_runs", pipeline_name=ingest, limit=6)
        if runs:
            ok = [r for r in runs if r["status"] != "FAILED"]
            _fact(state, "ingest_history", f"{ingest} : {len(ok)}/{len(runs)} runs récents réussis ; le pipeline tourne, "
                  "c'est donc le contenu de l'extraction qui est ancien.", [f"run:{r['run_id']}" for r in runs])
        related, sources = [], []
        for other in tb.call("get_active_incidents"):
            if other["incident_id"] == inc["incident_id"] or not other["dedup_key"].startswith("QUALITY:"):
                continue
            rule = tb.call("get_rule_definition", rule_id=other["dedup_key"].split(":", 1)[1])
            if rule["check"].get("ref_dataset") == c["dataset"]:
                related.append(label(other["incident_id"]))
                sources += [f"incident:{other['incident_id']}", f"rule:{rule['rule_id']}@v{rule['rule_version']}"]
        if related:
            c["related_labels"] = related
            _fact(state, "related_incidents", f"Incidents actifs dont la règle dépend de {c['dataset']} : {', '.join(related)}.", sources)
            edges = tb.call("get_lineage", asset_id=f"silver.{c['dataset']}", direction="downstream")
            down = [e for e in edges if e["to_asset"].startswith(("quarantine.", "gold."))]
            if down:
                _fact(state, "lineage_dependency", f"En aval de silver.{c['dataset']} : " + ", ".join(sorted({e['to_asset'] for e in down})) + ".",
                      [f"lineage:{e['from_asset']}->{e['to_asset']}" for e in down])

    if not inc["dedup_key"].startswith("QUALITY:"):  # échec de run ou volume
        history = tb.call("get_incident_history", dedup_key=inc["dedup_key"])
        runs = tb.call("get_recent_runs", pipeline_name=inc["pipeline_name"], limit=6)
        c["recurrent_failures"] = len(history) > 1 or inc["occurrence_count"] > 1
        ok = [r for r in runs if r["status"] != "FAILED"]
        _fact(state, "run_history",
              f"{inc['pipeline_name']} : {len(ok)}/{len(runs)} runs récents réussis"
              + (f", dernier succès {ok[0]['start_time']}" if ok else "")
              + f" ; {len(history)} incident(s) avec la même cause dans l'historique.",
              [f"run:{r['run_id']}" for r in runs] + [f"incident:{h['incident_id']}" for h in history])

    if "dataset" in c:  # à qui s'adresser
        meta = tb.call("get_column_metadata", asset_id=f"silver.{c['dataset']}")
        if meta["asset"]:
            c["steward"] = meta["asset"]["steward_id"]
            _fact(state, "owner", f"silver.{c['dataset']} : Data Owner {meta['asset']['owner_id']}, Data Steward {meta['asset']['steward_id']}.",
                  [f"catalog:silver.{c['dataset']}"])
    return state


def recommendation_agent(state: State) -> State:
    state["trace"].append("recommendation_agent")
    state["hypotheses"], state["recommendations"] = reason(state["evidence"])
    return state


def guardrail(state: State) -> State:
    state["trace"].append("guardrail")
    inc = state["incident"]
    key = inc["dedup_key"]
    dim = state["evidence"].ctx.get("dimension")
    incident_type = (
        "REFERENTIAL_INTEGRITY" if dim == "integrity" else "FRESHNESS" if dim == "freshness"
        else f"DATA_{(dim or 'quality').upper()}" if key.startswith("QUALITY:") else inc["error_code"] or "RUN_FAILURE"
    )
    report = Report(agent_name=AGENT_NAME, reasoner=REASONER_NAME, incident_id=inc["incident_id"], incident_type=incident_type,
                    severity=inc["severity"], facts=state["facts"], hypotheses=state["hypotheses"], recommendations=state["recommendations"])
    validate(report, {s for call in state["toolbox"].calls for s in call.sources})  # lève GuardrailViolation
    state["report"] = report
    return state


def persist(state: State) -> State:
    state["trace"].append("persist")
    tb = state["toolbox"]
    calls = [{"tool": c.tool, "args": c.args, "sources": len(c.sources)} for c in tb.calls]
    state["report_id"] = save_report(tb.db_path, state["report"], calls) if state.get("persist", True) else None
    return state


def build_graph():
    g = StateGraph(State)
    for name, fn in [("load_context", load_context), ("quality_agent", quality_agent), ("investigation_agent", investigation_agent),
                     ("recommendation_agent", recommendation_agent), ("guardrail", guardrail), ("persist", persist)]:
        g.add_node(name, fn)
    g.add_edge(START, "load_context")
    g.add_conditional_edges("load_context", route, {"quality_agent": "quality_agent", "investigation_agent": "investigation_agent"})
    g.add_edge("quality_agent", "investigation_agent")
    g.add_edge("investigation_agent", "recommendation_agent")
    g.add_edge("recommendation_agent", "guardrail")
    g.add_edge("guardrail", "persist")
    g.add_edge("persist", END)
    return g.compile()


def investigate(db_path: Path, incident_ref: str | int, persist_report: bool = True) -> State:
    from src.incidents.store import parse_id

    return build_graph().invoke({"incident_id": parse_id(incident_ref), "toolbox": Toolbox(db_path), "persist": persist_report})
