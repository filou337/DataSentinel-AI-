"""Scores qualité calculés à partir des résultats d'un run.

Trois lectures complémentaires (cf. cahier, section 5) :
- rules_pass_rate : part des règles réussies. Simple, mais une règle qui échoue
  sur 1 ligne pèse autant qu'une règle qui échoue sur toutes.
- row_conformity  : moyenne, par règle, de la part de lignes conformes.
- weighted_score  : row_conformity pondérée par la sévérité (LOW=1 ... CRITICAL=4).
Les règles en ERROR (non évaluables) sont exclues et comptées à part.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from src.quality.rules import SEVERITY_WEIGHTS


def compute_scores(results: Iterable[Mapping]) -> dict:
    results = list(results)
    evaluated = [r for r in results if r["status"] in ("PASSED", "FAILED")]
    errors_count = sum(1 for r in results if r["status"] == "ERROR")
    if not evaluated:
        return {"rules_evaluated": 0, "rules_pass_rate": None, "row_conformity": None, "weighted_score": None, "rules_in_error": errors_count}

    def conformity(r: Mapping) -> float:
        checked = r["rows_checked"]
        if not checked:
            return 1.0 if r["status"] == "PASSED" else 0.0
        return 1 - min(r["affected_rows"], checked) / checked

    weights = [SEVERITY_WEIGHTS[r["severity"]] for r in evaluated]
    conf = [conformity(r) for r in evaluated]
    return {
        "rules_evaluated": len(evaluated),
        "rules_pass_rate": round(100 * sum(r["status"] == "PASSED" for r in evaluated) / len(evaluated), 2),
        "row_conformity": round(100 * sum(conf) / len(conf), 2),
        "weighted_score": round(100 * sum(w * c for w, c in zip(weights, conf)) / sum(weights), 2),
        "rules_in_error": errors_count,
    }
