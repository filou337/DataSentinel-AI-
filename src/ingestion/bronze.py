"""Ingestion Bronze : copie historisée des CSV sources + métadonnées techniques.

- Toutes les colonnes sont lues en STRING : Bronze conserve la donnée telle que reçue.
- Idempotence : un fichier déjà ingéré (même empreinte SHA-256) n'est pas réécrit.
- Échecs explicites : fichier absent (SOURCE_FILE_MISSING), colonnes inattendues (SCHEMA_MISMATCH).
"""

from __future__ import annotations

import hashlib
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import DatasetSpec, Paths
from src.monitoring.runs import PipelineError, Run

TRANSFORMATION_VERSION = "bronze_v1"


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _already_ingested(spark: SparkSession, table_path: Path, file_hash: str) -> bool:
    if not DeltaTable.isDeltaTable(spark, str(table_path)):
        return False
    return spark.read.format("delta").load(str(table_path)).where(F.col("file_hash") == file_hash).limit(1).count() > 0


def ingest_dataset(spark: SparkSession, spec: DatasetSpec, paths: Paths, run: Run) -> int:
    """Ingère un CSV dans bronze/<table>. Retourne le nombre de lignes écrites."""
    src = paths.raw / spec.file
    if not src.exists():
        raise PipelineError("SOURCE_FILE_MISSING", f"Fichier source absent : {spec.file}")

    df = spark.read.option("header", True).option("inferSchema", False).csv(str(src))
    expected, actual = list(spec.columns), df.columns
    if actual != expected:
        missing, extra = sorted(set(expected) - set(actual)), sorted(set(actual) - set(expected))
        raise PipelineError(
            "SCHEMA_MISMATCH",
            f"{spec.table} : colonnes manquantes {missing}, inattendues {extra}" if missing or extra
            else f"{spec.table} : ordre des colonnes différent",
        )

    rows = df.count()
    run.rows_read += rows
    table_path = paths.bronze / spec.table
    file_hash = file_sha256(src)
    if _already_ingested(spark, table_path, file_hash):
        run.log("INFO", f"{spec.table} : fichier déjà ingéré (sha256 {file_hash[:12]}), rien à écrire")
        return 0
    if rows == 0:
        run.log("WARNING", f"{spec.table} : fichier vide", "SOURCE_FILE_EMPTY")

    bronze = (
        df.withColumn("record_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("")) for c in expected]), 256))
        .withColumn("source_system", F.lit(spec.source_system))
        .withColumn("source_file", F.lit(spec.file))
        .withColumn("file_hash", F.lit(file_hash))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("run_id", F.lit(run.run_id))
        .withColumn("transformation_version", F.lit(TRANSFORMATION_VERSION))
    )
    bronze.write.format("delta").mode("append").partitionBy("run_id").save(str(table_path))
    run.rows_written += rows
    run.log("INFO", f"{spec.table} : {rows} lignes ajoutées en Bronze")
    return rows
