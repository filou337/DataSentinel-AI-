"""Gold initiale : ventes journalières par catégorie.

Recalculée entièrement à chaque run (overwrite), donc idempotente.
Seules les commandes valides y entrent : celles en quarantaine (règle bloquante en
échec) sont exclues. Gold dépend donc de l'étape qualité.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import Paths
from src.monitoring.runs import PipelineError, Run

GOLD_TABLE = "sales_daily"


def build_sales_daily(spark: SparkSession, paths: Paths, run: Run) -> int:
    orders_path, products_path = paths.silver / "erp_orders", paths.silver / "erp_products"
    quarantine_path = paths.quarantine / "erp_orders"
    for p in (orders_path, products_path, quarantine_path):
        if not DeltaTable.isDeltaTable(spark, str(p)):
            raise PipelineError("UPSTREAM_MISSING", f"Table absente : {p.parent.name}/{p.name} (lancer l'étape précédente)")

    all_orders = spark.read.format("delta").load(str(orders_path))
    rejected = spark.read.format("delta").load(str(quarantine_path)).select("order_id").distinct()
    orders = all_orders.join(rejected, "order_id", "left_anti")
    products = spark.read.format("delta").load(str(products_path)).select("product_id", "category")
    run.rows_read += all_orders.count()
    run.log("INFO", f"{rejected.count()} commandes en quarantaine exclues de Gold")

    sales = (
        orders.where((F.col("order_status") != "CANCELLED") & F.col("order_date").isNotNull())
        .join(products, "product_id", "left")
        .withColumn("category", F.coalesce("category", F.lit("Inconnue")))
        .groupBy("order_date", "category")
        .agg(
            F.countDistinct("order_id").alias("nb_orders"),
            F.sum("quantity").alias("quantity"),
            F.sum(F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)").alias("revenue"),
        )
        .withColumn("gold_run_id", F.lit(run.run_id))
        .withColumn("computed_at", F.current_timestamp())
    )
    sales.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(str(paths.gold / GOLD_TABLE))
    written = spark.read.format("delta").load(str(paths.gold / GOLD_TABLE)).count()
    run.rows_written += written
    run.log("INFO", f"gold.{GOLD_TABLE} : {written} lignes recalculées")
    return written
