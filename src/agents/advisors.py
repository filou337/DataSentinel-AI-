"""Agents sans incident déclencheur (cahier, section 8) :

- Data Quality Agent : priorise les anomalies du dernier contrôle.
- Governance Agent : repère les métadonnées manquantes et propose une documentation,
  soumise à validation (aucune modification du catalogue n'est faite par l'agent).
"""

from __future__ import annotations

from pathlib import Path

from src.agents.reasoning import REASONER_NAME
from src.agents.report import Fact, Hypothesis, Recommendation, Report, save_report, validate
from src.agents.tools import Toolbox
from src.governance.checks import PII_PATTERN
from src.quality.rules import SEVERITY_WEIGHTS


def quality_priorities(db_path: Path) -> list[dict]:
    """Règles en échec du dernier contrôle, de la plus prioritaire à la moins prioritaire.

    Priorité = poids de sévérité × 2 si bloquante, puis part de lignes touchées.
    Une règle déjà suivie par un incident actif est signalée.
    """
    tb = Toolbox(db_path)
    results = [r for r in tb.call("get_quality_results") if r["status"] == "FAILED"]
    tracked = {i["dedup_key"].split(":", 1)[1]: i["incident_id"] for i in tb.call("get_active_incidents") if i["dedup_key"].startswith("QUALITY:")}
    ranked = []
    for r in results:
        rate = r["affected_rows"] / r["rows_checked"] if r["rows_checked"] else 1.0
        weight = SEVERITY_WEIGHTS[r["severity"]] * (2 if r["blocking"] else 1)
        reasons = [r["severity"], "bloquante" if r["blocking"] else "non bloquante", f"{r['affected_rows']}/{r['rows_checked']} lignes ({100 * rate:.1f} %)"]
        if r["rule_id"] in tracked:
            reasons.append(f"incident INC-{tracked[r['rule_id']]:04d} ouvert")
        ranked.append({"rule_id": r["rule_id"], "dataset": r["dataset"], "priority": round(weight * (1 + rate), 2),
                       "reasons": ", ".join(reasons), "sample_keys": r["sample_keys"][:5], "result_id": r["result_id"]})
    return sorted(ranked, key=lambda x: (-x["priority"], x["rule_id"]))


# Contrôle de gouvernance en échec -> (hypothèse, recommandation)
GOVERNANCE_PLAYBOOK = {
    "COLUMNS_DOCUMENTED": ("Le schéma a évolué sans mise à jour du catalogue.", "Compléter la documentation des colonnes (brouillon ci-dessous) puis la faire valider par le Data Steward."),
    "DOCUMENTATION_UP_TO_DATE": ("Des colonnes documentées ont été supprimées ou renommées.", "Retirer ou renommer les colonnes obsolètes dans config/catalog.yaml après accord du Data Owner."),
    "PII_CLASSIFIED": ("Une donnée personnelle n'est pas classée : risque de diffusion non maîtrisée.", "Classer la colonne « personnel » et vérifier qui y accède."),
    "OWNER_ASSIGNED": ("Personne n'est responsable de cet asset.", "Désigner un Data Owner et un Data Steward existants."),
    "DESCRIPTION_PRESENT": ("L'asset n'a pas de description métier.", "Rédiger la description avec le Data Owner."),
    "ASSET_EXISTS": ("Un asset catalogué n'existe pas (pas encore produit, ou supprimé).", "Vérifier le pipeline qui le produit, ou retirer l'asset du catalogue."),
    "NO_UNDECLARED_ASSET": ("Une table a été créée hors du processus de gouvernance.", "Cataloguer la table (owner, description, lineage) ou la supprimer."),
    "LINEAGE_DOCUMENTED": ("Les dépendances de l'asset ne sont pas déclarées.", "Déclarer ses arêtes dans config/lineage.yaml."),
    "LINEAGE_REFERENCES_VALID": ("Le lineage cite un asset inconnu.", "Corriger config/lineage.yaml."),
    "QUALITY_RULES_OWNED": ("Une règle qualité n'a pas de responsable connu.", "Affecter la règle à un responsable du catalogue."),
    "GLOSSARY_VALID": ("Un terme du glossaire est incohérent avec le catalogue.", "Corriger config/glossary.yaml."),
}


def _draft_columns(tb: Toolbox, asset_id: str) -> list[str]:
    meta = tb.call("get_column_metadata", asset_id=asset_id)
    steward = (meta["asset"] or {}).get("steward_id", "le Data Steward")
    drafts = []
    for col in meta["columns"]:
        if col["documented"]:
            continue
        name = col["column_name"]
        classification = "personnel" if PII_PATTERN.search(name) else "interne"
        drafts.append(f"{name}: {{business_name: {name.replace('_', ' ').capitalize()}, definition: \"À rédiger par {steward}\", "
                      f"classification: {classification}, nullable: true}}  # type observé : {col['data_type']}")
    return drafts


def governance_review(db_path: Path, persist_report: bool = True) -> tuple[Report | None, int | None]:
    tb = Toolbox(db_path)
    findings = tb.call("get_governance_findings")
    if not findings["failed_checks"]:
        return None, None
    facts, hyps, recs = [], [], []
    by_type: dict[str, list[dict]] = {}
    for check in findings["failed_checks"]:
        by_type.setdefault(check["check_type"], []).append(check)
    for check_type, checks in sorted(by_type.items()):
        fact_ids = []
        for c in checks:
            fid = f"F{len(facts) + 1}"
            facts.append(Fact(id=fid, statement=f"{check_type} en échec sur {c['asset_id']} : {c['evidence']}", sources=[f"governance_check:{c['check_id']}"]))
            fact_ids.append(fid)
        hypothesis, action = GOVERNANCE_PLAYBOOK.get(check_type, ("Écart de gouvernance non répertorié.", "Analyser le contrôle avec le Data Steward."))
        hid = f"H{len(hyps) + 1}"
        hyps.append(Hypothesis(id=hid, statement=hypothesis, confidence="medium", supported_by=fact_ids))
        if check_type == "COLUMNS_DOCUMENTED":
            drafts = [d for c in checks for d in _draft_columns(tb, c["asset_id"])]
            if drafts:
                action += " Brouillon : " + " | ".join(drafts)
        recs.append(Recommendation(id=f"A{len(recs) + 1}", action=action, kind="documentation", requires_approval=True, addresses=[hid]))

    report = Report(agent_name="governance_review", reasoner=REASONER_NAME, incident_type="GOVERNANCE", facts=facts, hypotheses=hyps, recommendations=recs)
    validate(report, {s for call in tb.calls for s in call.sources})
    calls = [{"tool": c.tool, "args": c.args, "sources": len(c.sources)} for c in tb.calls]
    return report, (save_report(db_path, report, calls) if persist_report else None)
