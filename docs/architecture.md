# Architecture

## Flux de données

```mermaid
flowchart LR
    subgraph Sources["Sources (CSV fictifs)"]
        ERP["ERP<br/>orders, products"]
        CRM["CRM<br/>customers, leads"]
    end

    subgraph Lakehouse["Lakehouse Delta (PySpark local)"]
        B["Bronze<br/>copie historisée<br/>+ métadonnées"]
        S["Silver<br/>typé, dédoublonné<br/>MERGE idempotent"]
        Q["Quarantaine<br/>règles bloquantes"]
        G["Gold<br/>sales_daily<br/>commandes valides"]
    end

    subgraph Controle["Contrôle (SQLite)"]
        DQ["Moteur qualité<br/>17 règles YAML"]
        GOV["Gouvernance<br/>catalogue, lineage"]
        OPS["Runs, logs,<br/>incidents"]
    end

    AG["Agents IA<br/>LangGraph, lecture seule"]
    UI["Streamlit<br/>8 pages"]
    H(("Validation<br/>humaine"))

    ERP --> B
    CRM --> B
    B --> S
    S --> DQ
    DQ --> Q
    S --> G
    Q -. exclusion .-> G
    S --> GOV
    B & S & DQ & G & GOV --> OPS
    OPS --> AG
    DQ --> AG
    GOV --> AG
    AG --> H
    G --> UI
    OPS --> UI
    AG --> UI
    H --> UI
```

## Étapes et runs

Chaque étape est un run tracé (`pipeline_runs`, `pipeline_logs`). La détection d'incidents
s'exécute après chaque lancement.

| Étape | Run | Lit | Écrit |
|---|---|---|---|
| Ingestion | `ingest_erp`, `ingest_crm` | `data/raw/*.csv` | `data/bronze/*` (Delta) |
| Silver | `silver_erp`, `silver_crm` | Bronze | `data/silver/*` (Delta, MERGE) |
| Qualité | `quality_checks` | Silver | `quality_results`, `data/quarantine/*` |
| Gold | `gold_sales_daily` | Silver, quarantaine | `data/gold/sales_daily` |
| Gouvernance | `governance_checks` | schémas Delta réels, `config/*.yaml` | catalogue, `governance_checks` |
| Détection | (après chaque lancement) | runs, résultats | `incidents`, `incident_events` |

## Choix techniques

**Delta pour les données, SQLite pour le suivi.** Les couches de données profitent des
transactions et du MERGE de Delta. Les tables de suivi (runs, logs, résultats, incidents,
rapports) sont petites, écrites souvent et lues par Streamlit : SQLite évite de démarrer
Spark pour les afficher. En production, ce rôle reviendrait à une base partagée ou aux
tables système de Databricks.

**Lecture Delta sans Spark dans l'application.** `deltalake` (delta-rs) lit les tables en
environ une seconde ; Spark reste réservé aux traitements.

**Règles déclaratives et déterministes.** Les règles qualité, le catalogue, le lineage, le
glossaire et la supervision sont décrits en YAML et validés au chargement (pydantic).
L'IA ne remplace aucune règle : elle lit leurs résultats.

**Heure de référence du lot.** Les contrôles de date et de fraîcheur se calculent par
rapport à l'heure d'extraction, pas à l'heure d'exécution : rejouer un lot donne toujours
le même résultat.

**Idempotence à chaque couche.** Bronze ignore un fichier déjà ingéré (même SHA-256),
Silver fait un MERGE sur la clé métier, Gold et la quarantaine sont recalculées.

**Gouvernance confrontée au réel.** Les types de colonnes ne sont pas déclarés : ils sont
lus dans les tables Delta. La documentation ne peut pas dériver sans qu'un contrôle échoue.

**Agents en lecture seule et sourcés.** Les outils ouvrent SQLite en mode `ro` ; chaque
fait cite une source renvoyée par un outil ; un garde-fou refuse tout rapport non sourcé
ou toute remédiation sans validation humaine. Le raisonnement est isolé dans un module,
remplaçable par un LLM soumis au même garde-fou.

## Trajectoire Azure

| MVP local | Cible Azure |
|---|---|
| CLI `python -m src.pipeline run` | Azure Data Factory (orchestration, déclencheurs, relances) |
| PySpark `local[*]` + Delta | Azure Databricks (jobs, clusters) |
| `config/catalog.yaml`, `lineage.yaml` | Unity Catalog (catalogue, permissions, lineage capturé) |
| SQLite (suivi) | Tables Delta ou base gérée, tables système Databricks |
| `logs/pipeline.jsonl` | Azure Monitor / Log Analytics |
| CSV fictifs | Connecteurs ERP/CRM réels |

`get_spark()` réutilise la session existante : sur Databricks, le code des traitements
s'exécute sans modification de la logique.
