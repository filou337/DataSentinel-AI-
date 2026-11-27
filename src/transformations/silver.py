"""Silver : données typées, normalisées et dédoublonnées sur la clé métier.

- Une ligne par clé métier : la version la plus récemment ingérée en Bronze.
- MERGE Delta sur la clé : relancer sans nouvelle donnée ne modifie rien (idempotent).
- Pas de suppression : une clé absente d'un nouvel extrait reste en Silver (upsert).
- Les valeurs non convertibles deviennent NULL et sont signalées (WARNING CAST_FAILURE).
  Les règles métier (email valide, quantité > 0...) relèvent du moteur qualité (Sprint 2).
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.config import DatasetSpec, Paths
from src.monitoring.runs import PipelineError, Run

TRANSFORMATION_VERSION = "silver_v1"
LOWERCASE_COLUMNS = {"email"}
TECH_COLUMNS = ["source_system", "record_hash", "ingestion_timestamp"]


def _normalize(df: DataFrame, spec: DatasetSpec) -> DataFrame:
    for col in spec.columns:
        v = F.trim(F.col(col))
        if col in LOWERCASE_COLUMNS:
            v = F.lower(v)
        df = df.withColumn(col, F.when(v == "", None).otherwise(v))
    return df


def _typed(df: DataFrame, spec: DatasetSpec) -> DataFrame:
    return df.select(
        *[F.expr(f"try_cast(`{c}` AS {t})").alias(c) if t != "string" else F.col(c) for c, t in spec.columns.items()],
        *TECH_COLUMNS,
        F.col("run_id").alias("bronze_run_id"),
    )


def build_dataset(spark: SparkSession, spec: DatasetSpec, paths: Paths, run: Run) -> int:
    bronze_path, silver_path = paths.bronze / spec.table, paths.silver / spec.table
    if not DeltaTable.isDeltaTable(spark, str(bronze_path)):
        raise PipelineError("UPSTREAM_MISSING", f"Table Bronze absente : {spec.table}")

    bronze = _normalize(spark.read.format("delta").load(str(bronze_path)), spec)
    run.rows_read += bronze.count()

    key = spec.business_key
    latest = Window.partitionBy(key).orderBy(F.col("ingestion_timestamp").desc(), F.col("record_hash"))
    current = bronze.where(F.col(key).isNotNull()).withColumn("_rn", F.row_number().over(latest)).where("_rn = 1").drop("_rn")

    null_keys = bronze.where(F.col(key).isNull()).count()
    if null_keys:
        run.log("WARNING", f"{spec.table} : {null_keys} lignes sans clé {key} ignorées", "NULL_BUSINESS_KEY")

    last_batch = bronze.where(F.col("run_id") == bronze.agg(F.max("run_id")).first()[0])
    dups = last_batch.count() - last_batch.select(key).distinct().count()
    if dups:
        run.log("INFO", f"{spec.table} : {dups} doublons de {key} écartés dans le dernier lot Bronze")

    silver = _typed(current, spec)
    for col, typ in spec.columns.items():
        if typ == "string":
            continue
        failed = current.join(silver.select(key, F.col(col).alias("_typed")), key).where(
            F.col(col).isNotNull() & F.col("_typed").isNull()
        ).count()
        if failed:
            run.log("WARNING", f"{spec.table}.{col} : {failed} valeurs non convertibles en {typ}", "CAST_FAILURE")

    silver = (
        silver.withColumn("silver_run_id", F.lit(run.run_id))
        .withColumn("silver_updated_at", F.current_timestamp())
        .withColumn("transformation_version", F.lit(TRANSFORMATION_VERSION))
    )

    if not DeltaTable.isDeltaTable(spark, str(silver_path)):
        silver.write.format("delta").save(str(silver_path))
        written = silver.count()
    else:
        target = DeltaTable.forPath(spark, str(silver_path))
        (
            target.alias("t")
            .merge(silver.alias("s"), f"t.`{key}` = s.`{key}`")
            .whenMatchedUpdateAll(condition="t.record_hash <> s.record_hash")
            .whenNotMatchedInsertAll()
            .execute()
        )
        metrics = target.history(1).select("operationMetrics").first()[0]
        written = int(metrics.get("numTargetRowsInserted", 0)) + int(metrics.get("numTargetRowsUpdated", 0))

    run.rows_written += written
    run.log("INFO", f"{spec.table} : {written} lignes insérées ou mises à jour en Silver")
    return written
