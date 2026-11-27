# DataSentinel AI

Plateforme de démonstration Data Quality, Data Governance & DataOps : données ERP/CRM
fictives, architecture Lakehouse Bronze/Silver/Gold, contrôles qualité, catalogue,
supervision des traitements et agents IA d'investigation soumis à validation humaine.

Le cahier de projet complet est dans [`docs/cahier/`](docs/cahier/DataSentinel_AI_Cahier_de_projet.pdf).

## État d'avancement

| Sprint | Contenu | État |
|---|---|---|
| 0 – Setup | Dépôt, environnement, générateur de données fictives | ✅ |
| 1 – Data Foundation | Ingestion Bronze, Silver, Gold initiale, suivi des runs | ✅ |
| 2 – Data Quality | Règles, résultats, score, quarantaine | ✅ |
| 3 – Governance | Catalogue, dictionnaire, glossaire, lineage, contrôles | ✅ |
| 4 – DataOps | Runs, logs, incidents | ⏳ |
| 5 – Agentic AI | Outils, orchestration, validation humaine | |
| 6 – Streamlit | Pages et KPI | |
| 7 – Industrialisation | Docker, CI, démo | |

## Prérequis

- Ubuntu, Python 3.11 (via pyenv : `pyenv install 3.11.14`)
- JDK 17 pour PySpark / Delta Lake : `sudo apt install openjdk-17-jdk`

Versions figées : PySpark 4.2.0 et delta-spark 4.4.1 (couple compatible), pandas 2.3.3.

## Installation

```bash
make install        # crée .venv et installe les dépendances
cp .env.example .env
make data           # génère data/raw/ (CSV + manifeste d'anomalies)
make run            # Bronze -> Silver -> Gold
make runs           # derniers runs (statut, volumes, code d'erreur)
make quality        # résultats du dernier contrôle qualité + score
make governance     # KPI de gouvernance + contrôles en échec
.venv/bin/python -m src.pipeline lineage gold.sales_daily   # dépendances amont
make test-fast      # tests sans Spark ; `make test` pour tout
```

Étapes isolées : `python -m src.pipeline run --step ingest --source crm`.

## Pipeline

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

## Structure

```
app/            Interface Streamlit (Sprint 6)
config/         settings.yaml, puis règles qualité, catalogue, lineage
data/raw/       CSV sources générés (non versionnés, reproductibles)
data/bronze|silver|gold|quarantine/
docs/           Cahier de projet, documentation des sources
src/datagen/    Générateur de données fictives
src/ingestion|transformations|quality|governance|monitoring|incidents|agents/
tests/
```

## Données

Quatre jeux fictifs (ERP : `orders`, `products` ; CRM : `customers`, `leads`) avec
16 types d'anomalies injectées et tracées dans un manifeste. Détail dans
[`docs/data_sources.md`](docs/data_sources.md).

## Data Quality (Sprint 2)

17 règles déclaratives (`config/quality_rules.yaml`), validées au chargement par pydantic.
Chaque règle porte un `rule_id`, une `rule_version`, une dimension, une sévérité, un
caractère bloquant ou non et un responsable. Types de contrôle : `not_null`, `unique`,
`regex`, `accepted_values`, `foreign_key`, `range`, `not_future`, `expression`, `freshness`.

- **Déterministe et rejouable :** l'heure de référence (`not_future`, `freshness`) est celle
  de l'extraction du lot, pas l'heure d'exécution.
- **Résultats tracés :** `quality_results` garde, par run et par règle, le statut
  (PASSED / FAILED / ERROR), les volumes, la version de règle et jusqu'à 20 clés en exemple.
- **Une règle non évaluable** (table absente…) passe en ERROR sans arrêter les autres.
- **Quarantaine :** seules les règles bloquantes y envoient des lignes (une ligne par
  règle en échec, avec le motif). Elle reflète l'état courant de Silver.
- **Score :** trois lectures (cahier, section 5) : part des règles réussies, conformité
  moyenne des lignes, et conformité pondérée par la sévérité (LOW=1 … CRITICAL=4).

Les tests vérifient, règle par règle, que les lignes en échec sont **exactement** les
anomalies du manifeste du générateur.

## Data Governance (Sprint 3)

Trois fichiers déclaratifs, validés au chargement :

- `config/catalog.yaml` : responsables (Data Owner / Steward), dictionnaire métier par jeu
  source, colonnes techniques, et 16 assets de `raw` à `app` (couche, criticité,
  fréquence, description). Classification : public < interne < confidentiel < personnel.
- `config/lineage.yaml` : 16 arêtes source → Bronze → Silver → quarantaine → Gold → Streamlit.
- `config/glossary.yaml` : termes métier (commande valide, chiffre d'affaires, client actif…)
  avec propriétaire et formule.

**Le type des colonnes n'est pas déclaré** : il est lu dans le schéma Delta réel. Les
contrôles comparent donc la documentation à ce qui existe vraiment :

| Contrôle | Détecte |
|---|---|
| DESCRIPTION_PRESENT, OWNER_ASSIGNED | asset sans description, owner ou steward inconnu |
| ASSET_EXISTS, NO_UNDECLARED_ASSET | table cataloguée absente, table présente mais non cataloguée |
| COLUMNS_DOCUMENTED, DOCUMENTATION_UP_TO_DATE | colonne non documentée, colonne documentée disparue |
| PII_CLASSIFIED | colonne au nom personnel (email, phone, full_name…) non classée « personnel » |
| LINEAGE_DOCUMENTED, LINEAGE_REFERENCES_VALID | asset critique qui ne remonte pas à une source, arête vers un asset inconnu |
| QUALITY_RULES_OWNED, GLOSSARY_VALID | règle qualité sans responsable, terme lié à un asset inconnu |

KPI (cahier, section 6) : metadata, classification, ownership et lineage coverage,
governance compliance. Le catalogue est synchronisé dans SQLite (`data_assets`,
`data_columns`, `data_owners`, `lineage_edges`, `glossary_terms`) avec la sensibilité de
chaque asset déduite de ses colonnes, pour Streamlit et les agents.
