# Pipeline Bronze → Silver → Gold

| Étape | Run | Comportement |
|---|---|---|
| Bronze | `ingest_erp`, `ingest_crm` | CSV lus en STRING, ajout de `source_system`, `source_file`, `file_hash`, `ingestion_timestamp`, `run_id`, `record_hash`, `transformation_version`. Append Delta partitionné par `run_id`. Un fichier déjà ingéré (même SHA-256) est ignoré. |
| Silver | `silver_erp`, `silver_crm` | Trim, emails en minuscules, vide → NULL, typage (`try_cast`), une ligne par clé métier (dernière version ingérée). `MERGE` Delta sur la clé : relancer ne change rien. |
| Qualité | `quality_checks` | Règles de `config/quality_rules.yaml` évaluées sur Silver. Résultats dans `quality_results`, lignes en échec d'une règle bloquante dans `data/quarantine/<dataset>`. Run en WARNING si une règle échoue. |
| Gold | `gold_sales_daily` | Ventes par jour et catégorie, recalculées en `overwrite`, **hors commandes en quarantaine**. |
| Gouvernance | `governance_checks` | Catalogue confronté aux schémas réels des tables ; KPI de couverture. Run en WARNING si un contrôle échoue. |

Chaque étape est tracée dans `data/datasentinel.db` (SQLite) : tables `pipeline_runs` et
`pipeline_logs`, au format du cahier (section 7). Codes d'erreur : `SOURCE_FILE_MISSING`,
`SCHEMA_MISMATCH`, `UPSTREAM_MISSING`, `UNEXPECTED_ERROR` ; avertissements `CAST_FAILURE`,
`NULL_BUSINESS_KEY`, `SOURCE_FILE_EMPTY`. Le contrat des colonnes est dans `config/datasets.yaml`.

**Choix :** Delta pour les couches de données ; SQLite pour le suivi des runs (petites
écritures fréquentes, lisibles par Streamlit sans démarrer Spark).
