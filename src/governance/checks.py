"""Contrôles de gouvernance : la documentation est confrontée aux tables réelles.

Un score de gouvernance mesure la présence et le respect des dispositifs de gestion
(description, responsable, classification, lineage). Il est indépendant du score qualité :
une table peut être bien gouvernée et contenir des données fausses, ou l'inverse.
"""

from __future__ import annotations

import csv
import re
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.common.config import Paths, load_datasets
from src.governance.catalog import PHYSICAL_LAYERS, Asset, Catalog, load_catalog
from src.governance.store import save_checks, sync_catalog
from src.monitoring.runs import Run
from src.quality.rules import load_rules

# Noms de colonnes révélant une donnée personnelle : doivent être classées « personnel ».
PII_PATTERN = re.compile(r"(^|_)(full_name|first_name|last_name|email|phone|address|birth)", re.IGNORECASE)


def physical_columns(spark: SparkSession, paths: Paths, asset: Asset) -> dict[str, str] | None:
    """Schéma réel {colonne: type} de l'asset, None s'il n'existe pas (ou n'est pas physique)."""
    if asset.layer == "raw":
        specs = {s.table: s for s in load_datasets()}
        spec = specs.get(asset.dataset or "")
        path = paths.raw / spec.file if spec else None
        if not path or not path.exists():
            return None
        with path.open(encoding="utf-8") as f:
            return {c: "string (csv)" for c in next(csv.reader(f))}
    if asset.layer in PHYSICAL_LAYERS:
        path = getattr(paths, asset.layer) / asset.table
        if not DeltaTable.isDeltaTable(spark, str(path)):
            return None
        return {f.name: f.dataType.simpleString() for f in spark.read.format("delta").load(str(path)).schema}
    return None


def discover_tables(spark: SparkSession, paths: Paths) -> set[str]:
    """asset_id de toutes les tables Delta présentes sur disque."""
    found = set()
    for layer in PHYSICAL_LAYERS:
        root = getattr(paths, layer)
        if root.exists():
            found |= {f"{layer}.{d.name}" for d in root.iterdir() if (d / "_delta_log").is_dir()}
    return found


def evaluate(catalog: Catalog, schemas: dict[str, dict[str, str] | None], on_disk: set[str]) -> list[dict]:
    """Contrôles purs (sans Spark) : catalogue + schémas réels -> liste de contrôles."""
    checks: list[dict] = []

    def add(asset_id: str, check_type: str, ok: bool, evidence: str) -> None:
        checks.append({"asset_id": asset_id, "check_type": check_type, "status": "PASSED" if ok else "FAILED", "evidence": evidence})

    for a in catalog.assets.values():
        add(a.asset_id, "DESCRIPTION_PRESENT", bool(a.description.strip()), a.description[:80] or "description vide")
        missing_roles = [r for r in (a.owner_id, a.steward_id) if r not in catalog.owners]
        add(a.asset_id, "OWNER_ASSIGNED", not missing_roles,
            f"owner={a.owner_id}, steward={a.steward_id}" + (f" ; inconnus : {missing_roles}" if missing_roles else ""))

        if a.layer != "consumption":
            schema = schemas.get(a.asset_id)
            add(a.asset_id, "ASSET_EXISTS", schema is not None, "table présente" if schema is not None else "table ou fichier introuvable")
            if schema is not None:
                undocumented = [c for c in schema if catalog.column_doc(a, c) is None]
                add(a.asset_id, "COLUMNS_DOCUMENTED", not undocumented,
                    f"{len(schema) - len(undocumented)}/{len(schema)} colonnes documentées" + (f" ; manquantes : {undocumented}" if undocumented else ""))
                stale = [c for c in catalog.business_columns(a) if c not in schema]
                add(a.asset_id, "DOCUMENTATION_UP_TO_DATE", not stale,
                    "documentation alignée sur le schéma" if not stale else f"colonnes documentées absentes : {stale}")
                pii = [c for c in schema if PII_PATTERN.search(c)]
                wrong = [c for c in pii if (d := catalog.column_doc(a, c)) is None or d.classification != "personnel"]
                add(a.asset_id, "PII_CLASSIFIED", not wrong,
                    f"colonnes personnelles : {pii or 'aucune'}" + (f" ; mal classées : {wrong}" if wrong else ""))

        if a.layer != "raw":
            has_upstream = any(e.to_asset == a.asset_id for e in catalog.edges)
            traced = catalog.traces_to_source(a.asset_id)
            add(a.asset_id, "LINEAGE_DOCUMENTED", has_upstream and (traced or not a.critical),
                "remonte jusqu'à une source" if traced else ("amont déclaré" if has_upstream else "aucune dépendance déclarée"))

    undeclared = sorted(on_disk - set(catalog.assets))
    add("*", "NO_UNDECLARED_ASSET", not undeclared, f"tables non cataloguées : {undeclared}" if undeclared else "toutes les tables sont cataloguées")

    bad_edges = sorted({x for e in catalog.edges for x in (e.from_asset, e.to_asset) if x not in catalog.assets})
    add("*", "LINEAGE_REFERENCES_VALID", not bad_edges, f"assets inconnus : {bad_edges}" if bad_edges else f"{len(catalog.edges)} arêtes valides")

    rules = load_rules()
    silver = {a.table for a in catalog.assets.values() if a.layer == "silver"}
    orphan_rules = [r.rule_id for r in rules if r.owner_role not in catalog.owners or r.dataset not in silver]
    add("*", "QUALITY_RULES_OWNED", not orphan_rules,
        f"règles sans responsable ou dataset connu : {orphan_rules}" if orphan_rules else f"{len(rules)} règles avec responsable")

    bad_terms = [t.term for t in catalog.terms if t.owner_id not in catalog.owners or any(x not in catalog.assets for x in t.related_assets)]
    add("*", "GLOSSARY_VALID", not bad_terms, f"termes invalides : {bad_terms}" if bad_terms else f"{len(catalog.terms)} termes valides")
    return checks


def compute_kpis(catalog: Catalog, schemas: dict[str, dict[str, str] | None], checks: list[dict]) -> dict:
    """KPI de gouvernance du cahier (section 6), en pourcentage."""
    cols = [(catalog.assets[a], c) for a, s in schemas.items() if s for c in s]
    docs = [catalog.column_doc(a, c) for a, c in cols]
    critical = [a for a in catalog.assets.values() if a.critical]

    def pct(n: int, d: int) -> float | None:
        return round(100 * n / d, 2) if d else None

    return {
        "metadata_coverage": pct(sum(d is not None for d in docs), len(docs)),
        "classification_coverage": pct(sum(d is not None and d.classification is not None for d in docs), len(docs)),
        "ownership_coverage": pct(sum(a.owner_id in catalog.owners for a in critical), len(critical)),
        "lineage_coverage": pct(sum(catalog.traces_to_source(a.asset_id) for a in critical), len(critical)),
        "governance_compliance": pct(sum(c["status"] == "PASSED" for c in checks), len(checks)),
    }


def run_governance(spark: SparkSession, paths: Paths, run: Run) -> dict:
    catalog = load_catalog()
    schemas = {a.asset_id: physical_columns(spark, paths, a) for a in catalog.assets.values() if a.layer != "consumption"}
    checks = evaluate(catalog, schemas, discover_tables(spark, paths))
    kpis = compute_kpis(catalog, schemas, checks)

    checked_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for c in checks:
        c.update(run_id=run.run_id, checked_at=checked_at)
        if c["status"] == "FAILED":
            run.log("WARNING", f"{c['check_type']} {c['asset_id']} : {c['evidence']}", "GOVERNANCE_CHECK_FAILED")
    sync_catalog(paths.tracking_db, catalog, schemas)
    save_checks(paths.tracking_db, checks, kpis, run.run_id)
    run.rows_read += len(schemas)
    run.rows_written += len(checks)
    run.log("INFO", f"{len(checks)} contrôles de gouvernance ; conformité {kpis['governance_compliance']} %")
    return kpis
