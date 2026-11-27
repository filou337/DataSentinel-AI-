"""Moteur Data Quality.

Le test central compare, règle par règle, les lignes en échec aux anomalies déclarées
dans le manifeste du générateur : ni oubli, ni faux positif."""

import json
import shutil
import sqlite3

import pytest
import yaml
from pydantic import ValidationError
from pyspark.sql import functions as F

from src.common.config import Paths, load_datasets
from src.datagen.generate import Config, generate, write
from src.pipeline import run_pipeline
from src.quality.engine import failing_rows, reference_time
from src.quality.results import latest_results
from src.quality.rules import Rule, load_rules
from src.quality.score import compute_scores

# règle -> (anomalie, dataset, colonne) du manifeste ; None = la règle doit passer
EXPECTED = {
    "CUSTOMER_EMAIL_NOT_NULL": ("MISSING_VALUE", "crm_customers", "email"),
    "CUSTOMER_EMAIL_FORMAT_VALID": ("INVALID_FORMAT", "crm_customers", "email"),
    "CUSTOMER_EMAIL_UNIQUE": ("DUPLICATE", "crm_customers", "email"),
    "CUSTOMER_UPDATED_AFTER_CREATED": ("TEMPORAL_INCONSISTENCY", "crm_customers", "updated_at"),
    "LEAD_EMAIL_FORMAT_VALID": ("INVALID_FORMAT", "crm_leads", "email"),
    "LEAD_CREATED_NOT_FUTURE": ("TEMPORAL_INCONSISTENCY", "crm_leads", "created_at"),
    "LEAD_STATUS_ALLOWED": None,
    "PRODUCT_CATEGORY_NOT_NULL": ("MISSING_VALUE", "erp_products", "category"),
    "PRODUCT_PRICE_IN_RANGE": ("OUT_OF_RANGE", "erp_products", "list_price"),
    "ORDER_CUSTOMER_EXISTS": ("ORPHAN_REFERENCE", "erp_orders", "customer_id"),
    "ORDER_PRODUCT_EXISTS": ("ORPHAN_REFERENCE", "erp_orders", "product_id"),
    "ORDER_DATE_NOT_NULL": ("MISSING_VALUE", "erp_orders", "order_date"),
    "ORDER_DATE_NOT_FUTURE": ("TEMPORAL_INCONSISTENCY", "erp_orders", "order_date"),
    "ORDER_QUANTITY_POSITIVE": ("INVALID_VALUE", "erp_orders", "quantity"),
    "ORDER_UNIT_PRICE_POSITIVE": ("INVALID_VALUE", "erp_orders", "unit_price"),
    "ORDER_STATUS_ALLOWED": None,
}


# ---------------- tests rapides (sans Spark) ----------------

def test_rules_file_is_valid_and_fully_mapped():
    rules = load_rules()
    row_level = {r.rule_id for r in rules if r.row_level}
    assert row_level == set(EXPECTED)
    assert {r.rule_id for r in rules if not r.row_level} == {"CRM_FRESHNESS_WITHIN_SLA"}
    tables = {s.table for s in load_datasets()}
    assert all(r.dataset in tables for r in rules)


@pytest.mark.parametrize(
    "check",
    [{"type": "regex"}, {"type": "range"}, {"type": "foreign_key", "ref_dataset": "x"}, {"type": "inconnu"}],
)
def test_invalid_rule_is_rejected(check):
    base = yaml.safe_load((load_rules.__globals__["CONFIG_DIR"] / "quality_rules.yaml").read_text())["rules"][0]
    with pytest.raises(ValidationError):
        Rule(**{**base, "check": check})


def test_duplicate_rule_ids_rejected(tmp_path):
    raw = yaml.safe_load((load_rules.__globals__["CONFIG_DIR"] / "quality_rules.yaml").read_text())
    raw["rules"].append(raw["rules"][0])
    path = tmp_path / "rules.yaml"
    path.write_text(yaml.safe_dump(raw, allow_unicode=True))
    with pytest.raises(ValueError, match="double"):
        load_rules(path)


def test_scores():
    results = [
        {"status": "PASSED", "severity": "LOW", "rows_checked": 100, "affected_rows": 0},
        {"status": "FAILED", "severity": "HIGH", "rows_checked": 100, "affected_rows": 50},
        {"status": "ERROR", "severity": "HIGH", "rows_checked": 0, "affected_rows": 0},
    ]
    s = compute_scores(results)
    assert s["rules_evaluated"] == 2 and s["rules_in_error"] == 1
    assert s["rules_pass_rate"] == 50.0
    assert s["row_conformity"] == 75.0
    assert s["weighted_score"] == 62.5  # (1*1.0 + 3*0.5) / 4
    assert compute_scores([])["weighted_score"] is None


# ---------------- tests Spark ----------------

@pytest.fixture(scope="module")
def lake_run(tmp_path_factory, spark):
    paths = Paths.under(tmp_path_factory.mktemp("lake"))
    write(paths.raw, *generate(Config()))
    results = run_pipeline(paths)
    manifest = json.loads((paths.raw / "anomalies_manifest.json").read_text())["anomalies"]
    return paths, results, manifest


@pytest.mark.spark
def test_pipeline_statuses(lake_run):
    _, results, _ = lake_run
    assert results["quality_checks"] == "WARNING"  # des règles échouent, le run ne plante pas
    assert all(not s.startswith("FAILED") for s in results.values())


@pytest.mark.spark
@pytest.mark.parametrize("rule_id", sorted(EXPECTED))
def test_rule_finds_exactly_the_injected_anomalies(spark, lake_run, rule_id):
    paths, _, manifest = lake_run
    rule = next(r for r in load_rules() if r.rule_id == rule_id)
    key = {s.table: s.business_key for s in load_datasets()}[rule.dataset]
    df = spark.read.format("delta").load(str(paths.silver / rule.dataset))
    found = {r[0] for r in failing_rows(spark, rule, df, paths, reference_time(paths)).select(key).collect()}

    target = EXPECTED[rule_id]
    expected = set()
    if target:
        (entry,) = [e for e in manifest if (e["anomaly"], e["dataset"], e["column"]) == target]
        expected = set(entry["keys"])
    assert found == expected


@pytest.mark.spark
def test_results_persisted_with_traceability(lake_run):
    paths, _, _ = lake_run
    results = {r["rule_id"]: r for r in latest_results(paths.tracking_db)}
    assert len(results) == len(load_rules())
    orphan = results["ORDER_CUSTOMER_EXISTS"]
    assert orphan["status"] == "FAILED" and orphan["affected_rows"] == 60 and orphan["rows_checked"] == 3000
    assert orphan["rule_version"] == 1 and orphan["blocking"] == 1
    assert 0 < len(orphan["sample_keys"]) <= 20
    fresh = results["CRM_FRESHNESS_WITHIN_SLA"]
    assert fresh["status"] == "FAILED" and "SLA 24 h" in fresh["details"]
    assert results["ORDER_STATUS_ALLOWED"]["status"] == "PASSED"

    conn = sqlite3.connect(paths.tracking_db)
    run_status = conn.execute(
        "SELECT status FROM pipeline_runs WHERE run_id = ?", (orphan["run_id"],)
    ).fetchone()[0]
    assert run_status == "WARNING"
    assert conn.execute("SELECT COUNT(*) FROM quality_rules").fetchone()[0] == len(load_rules())


@pytest.mark.spark
def test_quarantine_holds_blocking_failures_only(spark, lake_run):
    paths, _, manifest = lake_run
    q = spark.read.format("delta").load(str(paths.quarantine / "erp_orders"))
    blocking = {r.rule_id for r in load_rules() if r.blocking and r.dataset == "erp_orders"}
    assert {r[0] for r in q.select("rule_id").distinct().collect()} == blocking
    assert q.where(F.col("reason").isNull() | F.col("quarantine_run_id").isNull()).count() == 0

    expected_orders = set()
    for e in manifest:
        if e["dataset"] == "erp_orders":
            expected_orders |= set(e["keys"])
    assert {r[0] for r in q.select("order_id").distinct().collect()} == expected_orders
    assert not (paths.quarantine / "crm_customers").exists()  # aucune règle bloquante sur les clients


@pytest.mark.spark
def test_gold_excludes_quarantined_orders(spark, lake_run):
    paths, _, _ = lake_run
    orders = spark.read.format("delta").load(str(paths.silver / "erp_orders"))
    rejected = spark.read.format("delta").load(str(paths.quarantine / "erp_orders")).select("order_id").distinct()
    valid = orders.join(rejected, "order_id", "left_anti").where("order_status != 'CANCELLED'")
    gold = spark.read.format("delta").load(str(paths.gold / "sales_daily"))
    assert gold.agg(F.sum("nb_orders")).first()[0] == valid.count()
    # « Inconnue » = produits sans catégorie (règle non bloquante) ; les produits
    # inexistants, eux, sont en quarantaine et n'arrivent jamais en Gold.
    products = spark.read.format("delta").load(str(paths.silver / "erp_products"))
    no_category = valid.join(products.where("category IS NULL"), "product_id").count()
    assert no_category > 0
    assert gold.where("category = 'Inconnue'").agg(F.sum("nb_orders")).first()[0] == no_category
    expected = valid.agg(F.sum(F.col("quantity") * F.col("unit_price"))).first()[0]
    assert gold.agg(F.sum("revenue")).first()[0] == pytest.approx(expected)


@pytest.mark.spark
def test_rerun_gives_identical_results(lake_run):
    paths, _, _ = lake_run
    first = latest_results(paths.tracking_db)
    run_pipeline(paths, steps=("quality",))
    second = latest_results(paths.tracking_db)
    strip = lambda rs: [(r["rule_id"], r["status"], r["affected_rows"], r["sample_keys"]) for r in rs]  # noqa: E731
    assert first[0]["run_id"] != second[0]["run_id"]
    assert strip(first) == strip(second)


@pytest.mark.spark
def test_missing_table_puts_rule_in_error_without_stopping_others(spark, tmp_path):
    paths = Paths.under(tmp_path)
    write(paths.raw, *generate(Config()))
    run_pipeline(paths, steps=("ingest", "silver"))
    shutil.rmtree(paths.silver / "crm_customers")

    assert run_pipeline(paths, steps=("quality",)) == {"quality_checks": "WARNING"}
    results = {r["rule_id"]: r for r in latest_results(paths.tracking_db)}
    assert results["ORDER_CUSTOMER_EXISTS"]["status"] == "ERROR"
    assert results["CUSTOMER_EMAIL_NOT_NULL"]["status"] == "ERROR"
    assert results["ORDER_QUANTITY_POSITIVE"]["status"] == "FAILED"
    assert compute_scores(results.values())["rules_in_error"] == 6


@pytest.mark.spark
@pytest.mark.parametrize("tz", ["UTC", "Europe/Paris", "Pacific/Auckland"])
def test_freshness_does_not_depend_on_machine_timezone(spark, monkeypatch, tz):
    """Régression : la CI (UTC) et un poste à Paris calculaient un âge différent d'une heure."""
    import time
    from datetime import datetime

    from src.quality.engine import _freshness

    monkeypatch.setenv("TZ", tz)
    time.tzset()
    try:
        rule = next(r for r in load_rules() if r.rule_id == "CRM_FRESHNESS_WITHIN_SLA")
        df = spark.sql("SELECT CAST('2026-11-24 04:29:34' AS TIMESTAMP) AS updated_at")
        status, details = _freshness(rule, df, datetime(2026, 11, 27, 6, 0))
        assert status == "FAILED"
        assert "2026-11-24 04:29 UTC, âge 73.5 h" in details
    finally:
        monkeypatch.undo()
        time.tzset()
