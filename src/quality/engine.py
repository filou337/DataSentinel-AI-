"""Moteur Data Quality : évalue les règles sur Silver, persiste les résultats,
alimente la quarantaine.

Déterministe : aucune IA ici. L'heure de référence (pour `not_future` et `freshness`)
est celle du lot extrait (data/raw/extract_metadata.json), pas l'heure d'exécution :
rejouer le même lot donne les mêmes résultats.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.config import DatasetSpec, Paths, load_datasets
from src.monitoring.runs import Run
from src.quality.results import save_results, sync_rules
from src.quality.rules import Rule, load_rules

SAMPLE_KEYS = 20


def reference_time(paths: Paths) -> datetime:
    """Heure de référence du lot : dernière extraction connue, sinon maintenant (UTC naïf)."""
    meta = paths.raw / "extract_metadata.json"
    if meta.exists():
        sources = json.loads(meta.read_text(encoding="utf-8")).get("sources", {})
        stamps = [datetime.fromisoformat(s["extracted_at"]) for s in sources.values() if "extracted_at" in s]
        if stamps:
            return max(stamps)
    return datetime.now(timezone.utc).replace(tzinfo=None)


def failing_rows(spark: SparkSession, rule: Rule, df: DataFrame, paths: Paths, ref: datetime) -> DataFrame:
    """Lignes de `df` qui ne respectent pas la règle (règles au niveau ligne)."""
    c, chk = F.col(rule.column), rule.check
    t = chk.type
    if t == "not_null":
        return df.where(c.isNull())
    if t == "unique":
        w = Window.partitionBy(rule.column)
        return df.where(c.isNotNull()).withColumn("_n", F.count(F.lit(1)).over(w)).where("_n > 1").drop("_n")
    if t == "regex":
        return df.where(c.isNotNull() & ~c.rlike(chk.param("pattern")))
    if t == "accepted_values":
        return df.where(c.isNotNull() & ~c.isin(chk.param("values")))
    if t == "foreign_key":
        ref_df = spark.read.format("delta").load(str(paths.silver / chk.param("ref_dataset")))
        ref_keys = ref_df.select(F.col(chk.param("ref_column")).alias(rule.column)).distinct()
        return df.where(c.isNotNull()).join(ref_keys, rule.column, "left_anti")
    if t == "range":
        bad: Column = F.lit(False)
        if chk.param("min") is not None:
            bad = bad | (c < chk.param("min"))
        if chk.param("max") is not None:
            bad = bad | (c > chk.param("max"))
        if chk.param("min_exclusive") is not None:
            bad = bad | (c <= chk.param("min_exclusive"))
        if chk.param("max_exclusive") is not None:
            bad = bad | (c >= chk.param("max_exclusive"))
        return df.where(c.isNotNull() & bad)
    if t == "not_future":
        dtype = dict(df.dtypes)[rule.column]
        return df.where(c.isNotNull() & (c > _ref_literal(ref, as_date=dtype == "date")))
    if t == "expression":
        return df.where(~F.coalesce(F.expr(chk.param("condition")), F.lit(True)))
    raise ValueError(f"{rule.rule_id} : type {t} non géré au niveau ligne")


def _ref_literal(ref: datetime, as_date: bool = False) -> Column:
    """Heure de référence comme littéral Spark, interprétée dans le fuseau de session (UTC).

    Ne jamais passer un datetime Python : PySpark l'interpréterait dans le fuseau local de
    la machine, et un contrôle donnerait un résultat différent à Paris et sur un serveur UTC.
    """
    if as_date:
        return F.to_date(F.lit(ref.date().isoformat()))
    return F.to_timestamp(F.lit(ref.strftime("%Y-%m-%d %H:%M:%S")))


def _freshness(rule: Rule, df: DataFrame, ref: datetime) -> tuple[str, str]:
    # Calcul entièrement dans Spark : collecter le timestamp en Python le convertirait
    # dans le fuseau local de la machine (écart d'une heure entre Paris et la CI).
    row = df.agg(F.max(rule.column).alias("latest")).select(
        F.date_format("latest", "yyyy-MM-dd HH:mm").alias("latest"),
        ((F.unix_timestamp(_ref_literal(ref)) - F.unix_timestamp("latest")) / 3600).alias("age_h"),
    ).first()
    if row["latest"] is None:
        return "FAILED", "aucune valeur pour mesurer la fraîcheur"
    latest, age_h = row["latest"], row["age_h"]
    limit = rule.check.param("max_age_hours")
    status = "PASSED" if age_h <= limit else "FAILED"
    return status, f"dernière mise à jour {latest} UTC, âge {age_h:.1f} h (SLA {limit} h)"


def run_quality(spark: SparkSession, paths: Paths, run: Run, ref: datetime | None = None) -> list[dict]:
    ref = ref or reference_time(paths)
    rules = load_rules()
    specs: dict[str, DatasetSpec] = {s.table: s for s in load_datasets()}
    sync_rules(paths.tracking_db, rules)
    run.log("INFO", f"Contrôle qualité de {len(rules)} règles, heure de référence {ref:%Y-%m-%dT%H:%M:%S}")

    tables: dict[str, DataFrame] = {}
    quarantine: dict[str, list[DataFrame]] = {}
    results: list[dict] = []
    cached: list[DataFrame] = []
    executed_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for rule in rules:
        res = {
            "run_id": run.run_id, "rule_id": rule.rule_id, "rule_version": rule.rule_version,
            "dataset": rule.dataset, "column_name": rule.column, "dimension": rule.dimension,
            "severity": rule.severity, "blocking": rule.blocking, "rows_checked": 0,
            "affected_rows": 0, "sample_keys": [], "details": None, "executed_at": executed_at,
        }
        try:
            path = paths.silver / rule.dataset
            if rule.dataset not in tables:
                if not DeltaTable.isDeltaTable(spark, str(path)):
                    raise LookupError(f"table Silver absente : {rule.dataset}")
                tables[rule.dataset] = spark.read.format("delta").load(str(path)).cache()
            df = tables[rule.dataset]
            res["rows_checked"] = df.count()
            if rule.row_level:
                key = specs[rule.dataset].business_key
                bad = failing_rows(spark, rule, df, paths, ref).cache()
                cached.append(bad)
                res["affected_rows"] = bad.count()
                res["sample_keys"] = sorted(r[0] for r in bad.select(key).limit(SAMPLE_KEYS).collect())
                res["status"] = "FAILED" if res["affected_rows"] else "PASSED"
                if rule.blocking:
                    quarantine.setdefault(rule.dataset, []).append(
                        bad.withColumn("rule_id", F.lit(rule.rule_id))
                        .withColumn("rule_version", F.lit(rule.rule_version))
                        .withColumn("severity", F.lit(rule.severity))
                        .withColumn("reason", F.lit(rule.description))
                    )
            else:
                res["rows_checked"] = 1
                res["status"], res["details"] = _freshness(rule, df, ref)
                res["affected_rows"] = int(res["status"] == "FAILED")
        except Exception as e:  # une règle non évaluable ne bloque pas les autres
            res["status"], res["details"] = "ERROR", f"{type(e).__name__}: {e}"[:300]
            run.log("WARNING", f"{rule.rule_id} non évaluée : {res['details']}", "RULE_ERROR")
        results.append(res)
        if res["status"] == "FAILED":
            run.log("WARNING", f"{rule.rule_id} : {res['affected_rows']}/{res['rows_checked']} en échec", "QUALITY_RULE_FAILED")

    _write_quarantine(spark, paths, run, rules, tables, quarantine)
    save_results(paths.tracking_db, results)
    run.rows_read += sum(t.count() for t in tables.values())
    for d in [*cached, *tables.values()]:
        d.unpersist()
    return results


def _write_quarantine(spark, paths: Paths, run: Run, rules: list[Rule], tables: dict[str, DataFrame], quarantine: dict) -> None:
    """Remplace la quarantaine de chaque dataset ayant des règles bloquantes.

    La quarantaine reflète l'état courant de Silver (overwrite) ; l'historique des
    échecs est conservé dans quality_results.
    """
    for dataset in sorted({r.dataset for r in rules if r.blocking} & set(tables)):
        parts = quarantine.get(dataset, [])
        if not parts:  # toutes ses règles bloquantes sont en ERROR : on ne touche pas à la quarantaine
            run.log("WARNING", f"quarantaine {dataset} non mise à jour : aucune règle bloquante évaluée", "RULE_ERROR")
            continue
        df = parts[0]
        for p in parts[1:]:
            df = df.unionByName(p)
        df = df.withColumn("quarantine_run_id", F.lit(run.run_id)).withColumn("quarantined_at", F.current_timestamp())
        df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(str(paths.quarantine / dataset))
        n = spark.read.format("delta").load(str(paths.quarantine / dataset)).count()
        run.rows_written += n
        run.log("INFO", f"quarantaine {dataset} : {n} lignes (une par règle bloquante en échec)")
