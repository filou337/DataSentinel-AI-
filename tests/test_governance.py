"""Gouvernance : chaque contrôle doit détecter l'écart qu'il surveille.

Les tests rapides partent d'un catalogue « parfait » (schémas réels simulés à partir de
la documentation) puis le dégradent un écart à la fois."""

import copy
import sqlite3

import pytest

from src.common.config import Paths
from src.datagen.generate import Config, generate, write
from src.governance.catalog import load_catalog
from src.governance.checks import compute_kpis, evaluate
from src.governance.store import latest_governance
from src.cli import show_lineage
from src.pipeline import run_pipeline

BRONZE_TECH = ["record_hash", "source_system", "source_file", "file_hash", "ingestion_timestamp", "run_id", "transformation_version"]


@pytest.fixture
def catalog():
    return copy.deepcopy(load_catalog())


@pytest.fixture
def schemas(catalog):
    """Schémas simulés, conformes à la documentation."""
    out = {}
    for a in catalog.assets.values():
        if a.layer == "consumption":
            continue
        cols = list(catalog.business_columns(a))
        if a.layer == "bronze":
            cols += BRONZE_TECH
        out[a.asset_id] = {c: "string" for c in cols}
    return out


def on_disk(schemas):
    return {a for a in schemas if not a.startswith("raw.")}


def failed(checks):
    return {(c["check_type"], c["asset_id"]) for c in checks if c["status"] == "FAILED"}


def test_documented_catalog_passes_everything(catalog, schemas):
    checks = evaluate(catalog, schemas, on_disk(schemas))
    assert failed(checks) == set()
    kpis = compute_kpis(catalog, schemas, checks)
    assert set(kpis.values()) == {100.0}


def test_undocumented_column_is_detected(catalog, schemas):
    schemas["silver.erp_orders"]["discount_rate"] = "double"
    checks = evaluate(catalog, schemas, on_disk(schemas))
    assert failed(checks) == {("COLUMNS_DOCUMENTED", "silver.erp_orders")}
    evidence = next(c["evidence"] for c in checks if c["check_type"] == "COLUMNS_DOCUMENTED" and c["status"] == "FAILED")
    assert "discount_rate" in evidence
    kpis = compute_kpis(catalog, schemas, checks)
    assert kpis["metadata_coverage"] < 100 and kpis["classification_coverage"] < 100


def test_dropped_column_makes_documentation_stale(catalog, schemas):
    del schemas["silver.crm_leads"]["source"]
    assert failed(evaluate(catalog, schemas, on_disk(schemas))) == {("DOCUMENTATION_UP_TO_DATE", "silver.crm_leads")}


def test_pii_not_classified_as_personal(catalog, schemas):
    catalog.datasets["crm_customers"]["phone"].classification = "interne"
    flagged = failed(evaluate(catalog, schemas, on_disk(schemas)))
    assert flagged == {("PII_CLASSIFIED", a) for a in schemas if a.split(".")[-1] in ("crm_customers", "customers")}


def test_undocumented_pii_column_is_flagged(catalog, schemas):
    schemas["silver.crm_leads"]["contact_phone"] = "string"
    flagged = failed(evaluate(catalog, schemas, on_disk(schemas)))
    assert ("PII_CLASSIFIED", "silver.crm_leads") in flagged


def test_missing_owner(catalog, schemas):
    catalog.assets["silver.crm_leads"].owner_id = None
    checks = evaluate(catalog, schemas, on_disk(schemas))
    assert failed(checks) == {("OWNER_ASSIGNED", "silver.crm_leads")}
    assert compute_kpis(catalog, schemas, checks)["ownership_coverage"] == 80.0  # 4/5 assets critiques


def test_broken_lineage(catalog, schemas):
    catalog.edges = [e for e in catalog.edges if not (e.from_asset == "bronze.crm_leads" and e.to_asset == "silver.crm_leads")]
    checks = evaluate(catalog, schemas, on_disk(schemas))
    assert failed(checks) == {("LINEAGE_DOCUMENTED", "silver.crm_leads")}
    assert compute_kpis(catalog, schemas, checks)["lineage_coverage"] == 80.0


def test_lineage_to_unknown_asset(catalog, schemas):
    edge = catalog.edges[0].model_copy(update={"from_asset": "raw.sap.invoices"})
    catalog.edges.append(edge)
    assert ("LINEAGE_REFERENCES_VALID", "*") in failed(evaluate(catalog, schemas, on_disk(schemas)))


def test_missing_and_undeclared_tables(catalog, schemas):
    schemas["gold.sales_daily"] = None
    disk = on_disk(schemas) | {"silver.tmp_export"}
    assert failed(evaluate(catalog, schemas, disk)) == {("ASSET_EXISTS", "gold.sales_daily"), ("NO_UNDECLARED_ASSET", "*")}


def test_invalid_glossary_term(catalog, schemas):
    catalog.terms[0].related_assets.append("gold.customer_360")
    assert failed(evaluate(catalog, schemas, on_disk(schemas))) == {("GLOSSARY_VALID", "*")}


def test_lineage_cli(capsys):
    assert show_lineage("gold.sales_daily") == 0
    out = capsys.readouterr().out
    for asset in ("raw.erp.orders", "raw.erp.products", "raw.crm.customers", "quarantine.erp_orders"):
        assert asset in out
    assert show_lineage("gold.inexistant") == 1


@pytest.mark.spark
def test_governance_on_real_tables(spark, tmp_path):
    paths = Paths.under(tmp_path)
    write(paths.raw, *generate(Config()))
    results = run_pipeline(paths)
    assert results["governance_checks"] == "OK"

    kpis, checks = latest_governance(paths.tracking_db)
    assert kpis["governance_compliance"] == 100.0 and kpis["metadata_coverage"] == 100.0
    assert checks and all(c["status"] == "PASSED" for c in checks)

    conn = sqlite3.connect(paths.tracking_db)
    types = dict(conn.execute("SELECT column_name, data_type FROM data_columns WHERE asset_id = 'silver.erp_orders'").fetchall())
    assert types["quantity"] == "int" and types["unit_price"] == "decimal(10,2)"
    assert {t for (t,) in conn.execute("SELECT DISTINCT data_type FROM data_columns WHERE asset_id = 'bronze.erp_orders' AND column_name = 'quantity'")} == {"string"}
    sensitivity = dict(conn.execute("SELECT asset_id, sensitivity FROM data_assets").fetchall())
    assert sensitivity["silver.crm_customers"] == "personnel"
    assert sensitivity["gold.sales_daily"] == "confidentiel"
    assert conn.execute("SELECT COUNT(*) FROM lineage_edges").fetchone()[0] == len(load_catalog().edges)

    # Une table créée hors catalogue est repérée au run suivant.
    spark.range(3).write.format("delta").save(str(paths.silver / "tmp_export"))
    assert run_pipeline(paths, steps=("governance",)) == {"governance_checks": "WARNING"}
    _, checks = latest_governance(paths.tracking_db)
    assert {(c["check_type"], c["asset_id"]) for c in checks if c["status"] == "FAILED"} == {("NO_UNDECLARED_ASSET", "*")}
