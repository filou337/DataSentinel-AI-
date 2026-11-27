"""Outils des agents : lecture seule, faits vérifiables, sources citées.

Garde-fous appliqués ici, pas dans les agents :
- seuls les outils enregistrés sont appelables, et tous sont en lecture seule
  (connexion SQLite ouverte en mode `ro`) ;
- chaque appel est journalisé (outil, arguments, sources) pour l'audit du rapport ;
- les sorties sont expurgées des emails et téléphones avant de quitter la couche outils.
"""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

EMAIL_RE = re.compile(r"[^\s@'\"]+@[^\s@'\"]+\.[A-Za-z]{2,}")
PHONE_RE = re.compile(r"(?<!\w)(?:\+33\s?|0)[1-9](?:[ .-]?\d{2}){4}(?!\w)")


def redact(value: Any) -> Any:
    """Masque emails et téléphones dans toute structure renvoyée par un outil."""
    if isinstance(value, str):
        return PHONE_RE.sub("[téléphone masqué]", EMAIL_RE.sub("[email masqué]", value))
    if isinstance(value, dict):
        return {k: redact(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(v) for v in value]
    return value


class ToolError(Exception):
    pass


@dataclass
class ToolCall:
    tool: str
    args: dict
    sources: list[str]


@dataclass
class Toolbox:
    """Accès en lecture seule à l'état de la plateforme, avec journal d'appels."""

    db_path: Path
    calls: list[ToolCall] = field(default_factory=list)

    def _conn(self) -> sqlite3.Connection:
        if not self.db_path.exists():
            raise ToolError(f"Base de suivi absente : {self.db_path}")
        conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        return conn

    def _query(self, sql: str, params: tuple = ()) -> list[dict]:
        conn = self._conn()
        try:
            return [dict(r) for r in conn.execute(sql, params).fetchall()]
        except sqlite3.OperationalError as e:  # table absente : l'étape correspondante n'a jamais tourné
            if "no such table" in str(e):
                return []
            raise
        finally:
            conn.close()

    def call(self, name: str, **args) -> Any:
        if name not in TOOLS:
            raise ToolError(f"Outil non autorisé : {name}")
        data, sources = TOOLS[name](self, **args)
        self.calls.append(ToolCall(name, args, sources))
        return redact(data)

    # ---------------- outils ----------------

    def get_incident(self, incident_id: int):
        rows = self._query("SELECT * FROM incidents WHERE incident_id = ?", (incident_id,))
        if not rows:
            raise ToolError(f"Incident introuvable : {incident_id}")
        return rows[0], [f"incident:{incident_id}"]

    def get_active_incidents(self):
        rows = self._query("SELECT * FROM incidents WHERE status IN ('OPEN', 'ACKNOWLEDGED') ORDER BY incident_id")
        return rows, [f"incident:{r['incident_id']}" for r in rows]

    def get_incident_history(self, dedup_key: str):
        """Tous les incidents (y compris clôturés) ayant la même cause, pour repérer une récurrence."""
        rows = self._query(
            "SELECT incident_id, status, occurrence_count, opened_at, closed_at, root_cause FROM incidents "
            "WHERE dedup_key = ? ORDER BY incident_id", (dedup_key,))
        return rows, [f"incident:{r['incident_id']}" for r in rows]

    def get_pipeline_run(self, run_id: str):
        rows = self._query("SELECT * FROM pipeline_runs WHERE run_id = ?", (run_id,))
        if not rows:
            raise ToolError(f"Run introuvable : {run_id}")
        return rows[0], [f"run:{run_id}"]

    def get_recent_runs(self, pipeline_name: str, limit: int = 5):
        rows = self._query("SELECT * FROM pipeline_runs WHERE pipeline_name = ? ORDER BY start_time DESC LIMIT ?", (pipeline_name, limit))
        return rows, [f"run:{r['run_id']}" for r in rows]

    def search_logs(self, run_id: str, min_level: str = "WARNING"):
        levels = {"INFO": ("INFO", "WARNING", "ERROR"), "WARNING": ("WARNING", "ERROR"), "ERROR": ("ERROR",)}[min_level]
        rows = self._query(
            f"SELECT * FROM pipeline_logs WHERE run_id = ? AND level IN ({','.join('?' * len(levels))}) ORDER BY log_id",
            (run_id, *levels),
        )
        return rows, [f"log:{r['log_id']}" for r in rows]

    def get_quality_results(self, run_id: str | None = None):
        if run_id is None:
            latest = self._query("SELECT run_id FROM quality_results ORDER BY result_id DESC LIMIT 1")
            if not latest:
                return [], []
            run_id = latest[0]["run_id"]
        rows = self._query("SELECT * FROM quality_results WHERE run_id = ? ORDER BY result_id", (run_id,))
        for r in rows:
            r["sample_keys"] = json.loads(r["sample_keys"])
        return rows, [f"quality_result:{r['result_id']}" for r in rows]

    def compare_quality_runs(self, rule_id: str, limit: int = 5):
        rows = self._query(
            "SELECT result_id, run_id, status, affected_rows, rows_checked, executed_at FROM quality_results "
            "WHERE rule_id = ? ORDER BY result_id DESC LIMIT ?",
            (rule_id, limit),
        )
        return rows, [f"quality_result:{r['result_id']}" for r in rows]

    def get_rule_definition(self, rule_id: str):
        rows = self._query("SELECT * FROM quality_rules WHERE rule_id = ?", (rule_id,))
        if not rows:
            raise ToolError(f"Règle inconnue : {rule_id}")
        rule = rows[0]
        rule["check"] = json.loads(rule.pop("check_json"))
        return rule, [f"rule:{rule_id}@v{rule['rule_version']}"]

    def get_lineage(self, asset_id: str, direction: str = "upstream"):
        """Arêtes amont (ou aval) d'un asset, parcours complet."""
        edges = self._query("SELECT * FROM lineage_edges")
        src, dst = ("to_asset", "from_asset") if direction == "upstream" else ("from_asset", "to_asset")
        seen, out, frontier = {asset_id}, [], [asset_id]
        while frontier:
            node = frontier.pop()
            for e in edges:
                if e[src] == node:
                    out.append(e)
                    if e[dst] not in seen:
                        seen.add(e[dst])
                        frontier.append(e[dst])
        return out, [f"lineage:{e['from_asset']}->{e['to_asset']}" for e in out]

    def get_column_metadata(self, asset_id: str):
        cols = self._query("SELECT * FROM data_columns WHERE asset_id = ? ORDER BY column_name", (asset_id,))
        asset = self._query("SELECT * FROM data_assets WHERE asset_id = ?", (asset_id,))
        return {"asset": asset[0] if asset else None, "columns": cols}, [f"catalog:{asset_id}"]

    def get_governance_findings(self):
        latest = self._query("SELECT run_id FROM governance_kpis ORDER BY rowid DESC LIMIT 1")
        if not latest:
            return {"kpis": None, "failed_checks": []}, []
        run_id = latest[0]["run_id"]
        kpis = self._query("SELECT * FROM governance_kpis WHERE run_id = ?", (run_id,))[0]
        failed = self._query("SELECT * FROM governance_checks WHERE run_id = ? AND status = 'FAILED' ORDER BY check_id", (run_id,))
        return {"kpis": kpis, "failed_checks": failed}, [f"governance_run:{run_id}"] + [f"governance_check:{c['check_id']}" for c in failed]


TOOLS: dict[str, Callable] = {
    name: getattr(Toolbox, name)
    for name in (
        "get_incident", "get_active_incidents", "get_incident_history", "get_pipeline_run", "get_recent_runs", "search_logs",
        "get_quality_results", "compare_quality_runs", "get_rule_definition", "get_lineage",
        "get_column_metadata", "get_governance_findings",
    )
}
