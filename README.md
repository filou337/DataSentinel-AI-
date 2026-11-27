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
| 4 – DataOps | Relances, incidents, logs structurés, indicateurs | ✅ |
| 5 – Agentic AI | Outils, orchestration LangGraph, garde-fous, validation humaine | ✅ (hors ligne) |
| 6 – Streamlit | 8 pages, filtres globaux, actions opérateur | ✅ |
| 7 – Industrialisation | Docker, CI, démo | ⏳ |

## Prérequis

- Ubuntu, Python 3.11 (via pyenv : `pyenv install 3.11.14`)
- JDK 17 pour PySpark / Delta Lake : `sudo apt install openjdk-17-jdk`

Versions figées : PySpark 4.2.0 et delta-spark 4.4.1 (couple compatible), pandas 2.3.3, LangGraph 1.2.24.

## Installation

```bash
make install        # crée .venv et installe les dépendances
cp .env.example .env
make data           # génère data/raw/ (CSV + manifeste d'anomalies)
make run            # Bronze -> Silver -> Gold
make app            # application Streamlit sur http://localhost:8501
make runs           # derniers runs (statut, volumes, code d'erreur)
make quality        # résultats du dernier contrôle qualité + score
make governance     # KPI de gouvernance + contrôles en échec
make ops            # indicateurs DataOps
make incidents      # incidents actifs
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
app/            Interface Streamlit : Home.py (navigation, filtres) + pages/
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

## DataOps et gestion des incidents (Sprint 4)

Toutes les commandes : `.venv/bin/python -m src.pipeline --help`.

**Relances automatiques** (`config/monitoring.yaml`) : une erreur transitoire
(`SOURCE_FILE_MISSING` : fichier en retard) est relancée 2 fois, 30 s d'intervalle.
Chaque tentative est un run distinct (`retry_count`), mais une panne ne compte qu'une fois.

**Détection** après chaque exécution, avec dédoublonnage par clé :

| Clé | Ouvre un incident quand | Catégorie |
|---|---|---|
| `RUN_FAILED:<pipeline>` | un run échoue après ses relances | selon le code (source, orchestration, code) |
| `QUALITY:<rule_id>` | règle HIGH/CRITICAL en échec sur ≥ 20 lignes, ou en hausse ≥ 50 % ; fraîcheur hors SLA | data / source |
| `VOLUME:<pipeline>` | une ingestion lit moins de 50 % du volume précédent | source |

**Cycle de vie** (cahier, section 7) :

```
DETECT ──> OPEN ──ack──> ACKNOWLEDGED ──rerun (validé)──> RESOLVED ──close + cause racine──> CLOSED
            ^ système      ^ opérateur       ^ opérateur        ^ vérifié par un run sain    ^ humain
```

Un incident RESOLVED qui se reproduit est rouvert ; un incident CLOSED, jamais. Chaque
transition est historisée dans `incident_events` (qui, quand, quel run).

**Indicateurs** (`make ops`) : taux de succès global et par pipeline, MTTD (de la première
tentative en échec à l'ouverture), MTTR (de l'ouverture à la vérification), backlog par
sévérité et ancienneté, volumes, heures depuis le dernier succès.

**Logs structurés** : `pipeline_logs` (SQLite) et copie JSON Lines dans `logs/pipeline.jsonl`.

### Scénario de démonstration

```bash
make data && make run                            # INC-0001 fraîcheur CRM, INC-0002 commandes orphelines
mv data/raw/crm/customers.csv /tmp/              # l'extraction CRM n'arrive pas
.venv/bin/python -m src.pipeline run --step ingest --source crm   # 3 tentatives -> INC-0003
.venv/bin/python -m src.pipeline incident INC-0003
.venv/bin/python -m src.pipeline ack INC-0003 --by operateur
mv /tmp/customers.csv data/raw/crm/              # le fichier est redéposé
.venv/bin/python -m src.pipeline rerun INC-0003 --by operateur    # reprise + contrôles aval -> RESOLVED
.venv/bin/python -m src.pipeline close INC-0003 --by operateur --root-cause "Extraction CRM non déposée à l'heure"
make ops
```

INC-0001 et INC-0002 restent ouverts : ils décrivent la désynchronisation ERP/CRM que
l'agent d'investigation (Sprint 5) devra relier.

## Agents IA (Sprint 5)

L'IA assiste l'investigation ; elle ne remplace ni le moteur de règles ni les décisions
humaines (cahier, section 8). Mode actuel : **hors ligne** (`offline-rules-v1`),
déterministe, sans clé d'API — exécutable en CI et par quiconque clone le dépôt.

```
load_context ──┬── incident qualité ── quality_agent ──┐
               └── incident de run ────────────────────┴── investigation_agent
                   ── recommendation_agent ── guardrail ── persist (PENDING)
```

Orchestration LangGraph (`src/agents/graph.py`, `agent graph` pour le Mermaid) :

| Agent | Rôle | Outils |
|---|---|---|
| Data Quality Agent | résultat de la règle, définition, tendance | `get_quality_results`, `get_rule_definition`, `compare_quality_runs` |
| Incident Investigation Agent | dépendances, historique, incidents liés, responsables | `get_lineage`, `get_recent_runs`, `search_logs`, `get_incident_history`, `get_active_incidents`, `get_column_metadata` |
| Recommendation Agent | hypothèses et actions (`src/agents/reasoning.py`) | — |
| Governance Agent | brouillon de documentation pour les écarts du catalogue | `get_governance_findings`, `get_column_metadata` |

**Garde-fous** (testés) :
- outils en **lecture seule** (SQLite ouvert en `mode=ro`), liste blanche, chaque appel journalisé ;
- emails et téléphones **masqués** dans toute sortie d'outil ;
- chaque fait cite des sources **renvoyées par un outil** ; chaque hypothèse s'appuie sur
  des faits ; une remédiation exige une **validation humaine** — sinon le rapport est refusé ;
- faits, hypothèses (avec niveau de confiance) et recommandations sont **séparés** ;
- l'agent ne change ni les données, ni les traitements, ni le statut des incidents ;
  valider un rapport n'exécute rien : l'opérateur lance lui-même `rerun`.

Rapports historisés dans `agent_reports` (faits, hypothèses, recommandations, outils
appelés, décision) et dans la chronologie de l'incident.

```bash
.venv/bin/python -m src.pipeline agent investigate INC-0002   # orphelins -> désynchronisation CRM (confiance haute)
.venv/bin/python -m src.pipeline agent approve R-0001 --by operateur --note "extraction demandée"
.venv/bin/python -m src.pipeline agent quality                 # anomalies par priorité
.venv/bin/python -m src.pipeline agent governance              # documentation manquante (brouillon)
```

**LLM :** le raisonnement est isolé dans `src/agents/reasoning.py`. Un fournisseur de modèle
pourra le remplacer en restant soumis au même garde-fou (sources vérifiées, validation
humaine) ; non branché à ce stade.

## Application Streamlit (Sprint 6)

`make app`, puis http://localhost:8501. L'application lit les résultats persistés
(SQLite en lecture seule, tables Delta via `deltalake`) : aucun chiffre codé en dur,
pas de Spark au démarrage.

| Page | Contenu |
|---|---|
| Vue d'ensemble | score qualité, conformité gouvernance, taux de succès, incidents actifs, CA sur commandes valides, état des pipelines |
| Sources | dernière ingestion et extraction par source, lots Bronze, contrat de colonnes, erreurs d'ingestion |
| Qualité | 3 scores, évolution, résultats par règle et dimension, détail d'une règle et lignes en quarantaine |
| Catalogue | recherche d'assets et de colonnes, responsables, sensibilité, glossaire |
| Lineage | graphe source → Bronze → Silver → quarantaine → Gold → app, amont/aval d'un asset |
| Gouvernance | 5 KPI de couverture, évolution, écarts à traiter |
| Supervision DataOps | MTTD, MTTR, historique et durées des runs, logs d'un run, incidents : prise en charge et clôture |
| Investigation IA | lancement de l'agent ; faits, hypothèses et actions visuellement distincts ; validation ou rejet |

- **Filtres globaux** (barre latérale) : période, source, jeu de données, environnement, sévérité.
- **Statuts** : toujours icône + libellé, jamais la couleur seule. Palette des graphiques
  validée pour le daltonisme (ordre fixe), une seule échelle par graphique, survol partout.
- **Données personnelles** : les colonnes classées « personnel » dans le catalogue sont
  masquées par défaut ; un interrupteur les affiche (données fictives).
- **Actions opérateur** : prise en charge, clôture (cause racine obligatoire), décision sur
  un rapport d'agent ; chaque action demande un nom et est historisée. La relance d'un
  incident (Spark) reste en ligne de commande, la page affiche la commande.
- **États vides** : chaque page indique quoi lancer quand ses données n'existent pas encore.
