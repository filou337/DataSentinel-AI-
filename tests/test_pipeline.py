"""Tests d'intégration Bronze -> Silver -> Gold (Spark local + Delta)."""

import csv
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from src.pipeline import run_pipeline
from tests.conftest import runs

pytestmark = pytest.mark.spark


def load(spark, path):
    return spark.read.format("delta").load(str(path))


def test_full_pipeline_then_rerun_is_idempotent(spark, lake):
    assert set(run_pipeline(lake).values()) == {"OK"}

    bronze = load(spark, lake.bronze / "crm_customers")
    assert bronze.count() == 508
    assert dict(bronze.dtypes)["customer_id"] == "string"
    meta = ["source_system", "source_file", "file_hash", "ingestion_timestamp", "run_id", "record_hash", "transformation_version"]
    assert bronze.where(" OR ".join(f"{c} IS NULL" for c in meta)).count() == 0
    assert bronze.select("source_system").distinct().first()[0] == "CRM"

    customers = load(spark, lake.silver / "crm_customers")
    assert customers.count() == 505  # 508 - 3 lignes dupliquées à l'identique
    assert customers.select("customer_id").distinct().count() == 505
    assert dict(customers.dtypes)["updated_at"] == "timestamp"
    assert customers.where(F.col("email").isNull()).count() == 8  # emails vides -> NULL
    assert customers.where(F.col("email") != F.lower("email")).count() == 0

    orders = load(spark, lake.silver / "erp_orders")
    assert orders.count() == 3000
    assert dict(orders.dtypes)["quantity"] == "int"
    assert dict(orders.dtypes)["unit_price"] == "decimal(10,2)"

    before = {t: load(spark, lake.silver / t).count() for t in ("erp_orders", "erp_products", "crm_customers", "crm_leads")}
    bronze_before = load(spark, lake.bronze / "erp_orders").count()

    assert set(run_pipeline(lake).values()) == {"OK"}
    r = runs(lake)
    assert r["ingest_erp"]["rows_written"] == 0
    assert r["silver_erp"]["rows_written"] == 0
    assert r["silver_crm"]["rows_written"] == 0
    assert load(spark, lake.bronze / "erp_orders").count() == bronze_before
    assert {t: load(spark, lake.silver / t).count() for t in before} == before


def test_new_extract_upserts_silver(spark, lake):
    run_pipeline(lake, steps=("ingest", "silver"), sources=("erp",))

    path = lake.raw / "erp" / "products.csv"
    rows = list(csv.DictReader(path.open(encoding="utf-8")))
    rows[0]["list_price"] = "999.99"
    rows.append({"product_id": "P0051", "product_name": "Nouveau", "category": "Outillage", "list_price": "42.00"})
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)

    run_pipeline(lake, steps=("ingest", "silver"), sources=("erp",))
    r = runs(lake)
    assert r["ingest_erp"]["rows_written"] == 51  # nouvel extrait : nouveau lot Bronze
    assert r["silver_erp"]["rows_written"] == 2  # 1 mise à jour + 1 insertion
    products = load(spark, lake.silver / "erp_products")
    assert products.count() == 51
    assert products.where("product_id = '{}'".format(rows[0]["product_id"])).first()["list_price"] == Decimal("999.99")
    assert load(spark, lake.bronze / "erp_products").select("run_id").distinct().count() == 2


def test_missing_source_file_fails_only_that_pipeline(lake):
    (lake.raw / "crm" / "customers.csv").unlink()

    results = run_pipeline(lake, steps=("ingest",))
    assert results == {"ingest_erp": "OK", "ingest_crm": "FAILED (SOURCE_FILE_MISSING)"}
    crm = runs(lake)["ingest_crm"]
    assert crm["status"] == "FAILED"
    assert crm["error_code"] == "SOURCE_FILE_MISSING"
    assert crm["end_time"] is not None


def test_unexpected_column_fails_with_schema_mismatch(lake):
    path = lake.raw / "erp" / "products.csv"
    lines = path.read_text(encoding="utf-8").splitlines()
    lines[0] = lines[0].replace("list_price", "price")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    results = run_pipeline(lake, steps=("ingest",), sources=("erp",))
    assert results["ingest_erp"] == "FAILED (SCHEMA_MISMATCH)"
    assert "list_price" in runs(lake)["ingest_erp"]["error_message"]


def test_silver_without_bronze_fails(lake):
    assert run_pipeline(lake, steps=("silver",), sources=("crm",)) == {"silver_crm": "FAILED (UPSTREAM_MISSING)"}


def test_gold_revenue_matches_silver(spark, lake):
    run_pipeline(lake)
    orders = load(spark, lake.silver / "erp_orders").where("order_status != 'CANCELLED' AND order_date IS NOT NULL")
    expected = orders.agg(F.sum(F.col("quantity") * F.col("unit_price"))).first()[0]
    gold = load(spark, lake.gold / "sales_daily")
    assert gold.agg(F.sum("revenue")).first()[0] == pytest.approx(expected)
    assert gold.agg(F.sum("nb_orders")).first()[0] == orders.count()
