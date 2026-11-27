"""Session Spark locale avec Delta Lake.

Sur Databricks, la session existe déjà : `get_spark()` la réutilise (getOrCreate).

La JVM écrit au démarrage la résolution des dépendances Ivy (une quarantaine de lignes)
puis ses avertissements. Sa sortie est redirigée vers logs/spark-jvm.log, et affichée
si le démarrage échoue. DATASENTINEL_SPARK_VERBOSE=1 la laisse dans le terminal.
"""

from __future__ import annotations

import os
import sys
from contextlib import contextmanager

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.common.config import default_paths


@contextmanager
def _jvm_output_to_file():
    """Redirige les descripteurs 1 et 2 pendant le lancement de la JVM, qui en hérite."""
    if os.environ.get("DATASENTINEL_SPARK_VERBOSE") == "1" or SparkSession.getActiveSession() is not None:
        yield
        return
    log_path = default_paths().logs / "spark-jvm.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    sys.stdout.flush()
    sys.stderr.flush()
    saved = os.dup(1), os.dup(2)
    with open(log_path, "ab") as log:
        os.dup2(log.fileno(), 1)
        os.dup2(log.fileno(), 2)
        try:
            yield
        except Exception:
            os.dup2(saved[0], 1)
            os.dup2(saved[1], 2)
            tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-40:]
            print(f"Échec du démarrage de Spark. Fin de {log_path} :", *tail, sep="\n", file=sys.stderr)
            raise
        finally:
            os.dup2(saved[0], 1)
            os.dup2(saved[1], 2)
            os.close(saved[0])
            os.close(saved[1])


def get_spark(app_name: str = "datasentinel") -> SparkSession:
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Petits volumes : 200 partitions de shuffle par défaut ne servent qu'à ralentir.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    with _jvm_output_to_file():
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
