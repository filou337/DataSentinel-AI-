# DataSentinel AI

Plateforme de démonstration **Data Quality, Data Governance et DataOps** sur des données
ERP et CRM fictives : pipelines PySpark en architecture Lakehouse (Bronze / Silver / Gold
sur Delta Lake), contrôles qualité avec quarantaine, catalogue et lineage confrontés aux
tables réelles, gestion des incidents, et agents IA d'investigation dont chaque
recommandation reste soumise à validation humaine. Le tout piloté depuis Streamlit.

![Vue d'ensemble](docs/screenshots/overview.png)

## Ce que montre le projet

Un pipeline peut réussir techniquement et produire des données fausses. Ici, le CRM arrive
avec 72 h de retard : 60 commandes référencent des clients qu'il ne connaît pas encore.

- **Qualité** : 17 règles déclaratives détectent exactement les anomalies injectées ; les
  commandes concernées partent en quarantaine et sont exclues du chiffre d'affaires.
- **Gouvernance** : le lineage relie le chiffre d'affaires au fichier CRM en retard ; la
  documentation est vérifiée contre le schéma réel des tables.
- **DataOps** : les incidents s'ouvrent, se dédoublonnent et se résolvent après
  vérification par un run sain ; la clôture exige une cause racine.
- **Agents IA** : l'agent relie seul les commandes orphelines au retard du CRM, en citant
  ses sources, et propose des actions qu'un opérateur valide ou rejette.

| Investigation IA : faits, hypothèses, actions | Lineage |
|---|---|
| ![Investigation](docs/screenshots/investigation.png) | ![Lineage](docs/screenshots/lineage.png) |

## Démarrage rapide

**Avec Docker** (rien d'autre à installer) :

```bash
docker compose up --build      # génère les données, exécute le pipeline, lance l'application
```

Puis http://localhost:8501.

**En local** (Ubuntu, Python 3.11, JDK 17 : `sudo apt install openjdk-17-jdk`) :

```bash
make install        # .venv + dépendances figées
make data           # CSV ERP/CRM fictifs + manifeste des anomalies injectées
make run            # ingestion, Silver, qualité, Gold, gouvernance, détection d'incidents
make app            # http://localhost:8501
make demo           # scénario d'incident complet (fichier CRM manquant -> clôture)
make help           # toutes les commandes
```

La ligne de commande complète (incidents, agents, lineage…) : `.venv/bin/python -m src.pipeline --help`.

## Architecture

```mermaid
flowchart LR
    CSV["CSV ERP / CRM"] --> B["Bronze"] --> S["Silver"] --> DQ["Qualité"]
    DQ --> Q["Quarantaine"]
    S --> G["Gold"]
    Q -. exclusion .-> G
    S --> GOV["Gouvernance"]
    DQ & GOV --> OPS["Runs, incidents"]
    OPS --> AG["Agents IA"] --> H(("Humain"))
    G & OPS & AG --> UI["Streamlit"]
```

| Brique | Choix |
|---|---|
| Traitements | Python 3.11, PySpark 4.2, Delta Lake 4.4 |
| Suivi | SQLite (runs, logs, résultats, incidents, rapports) |
| Règles, catalogue, lineage | YAML validé par pydantic |
| Agents | LangGraph, outils en lecture seule, raisonnement hors ligne |
| Interface | Streamlit, Plotly, lecture Delta par deltalake (sans Spark) |
| Industrialisation | pytest, Docker, GitHub Actions |

Détails et choix techniques : [docs/architecture.md](docs/architecture.md).

## Documentation

| Document | Contenu |
|---|---|
| [Architecture](docs/architecture.md) | flux, étapes, choix techniques, trajectoire Azure |
| [Guide de démonstration](docs/demo.md) | déroulé de 10 minutes et questions probables |
| [Sources](docs/data_sources.md) | dictionnaire des CSV et anomalies injectées |
| [Pipeline](docs/pipeline.md) | Bronze, Silver, Gold, idempotence, codes d'erreur |
| [Qualité](docs/data-quality.md) | règles, quarantaine, scores |
| [Gouvernance](docs/governance.md) | catalogue, lineage, glossaire, contrôles |
| [DataOps](docs/dataops.md) | relances, détection, cycle de vie des incidents |
| [Agents IA](docs/agents.md) | workflow LangGraph, outils, garde-fous |
| [Application](docs/app.md) | pages, filtres, actions opérateur |
| [Cahier de projet](docs/cahier/DataSentinel_AI_Cahier_de_projet.pdf) | vision et périmètre initiaux |

## Tests

```bash
make test-fast      # ~15 s, sans Spark
make test           # ~11 min, tests Spark + Delta inclus (JDK 17 requis)
```

84 tests, dont : chaque règle qualité retrouve exactement les anomalies injectées ;
relancer le pipeline n'écrit rien de plus ; le scénario CRM complet (échec, incident,
relance, vérification, clôture) ; l'agent pose le bon diagnostic sur les données réelles ;
le garde-fou refuse un rapport non sourcé ; chaque page Streamlit s'affiche, même sans
données. La CI GitHub Actions exécute les tests rapides, les tests Spark et la
construction de l'image Docker.

## Structure

```
app/                  Streamlit : Home.py (navigation, filtres) et pages/
config/               datasets, règles qualité, catalogue, lineage, glossaire, supervision
data/                 raw, bronze, silver, quarantine, gold (générés, non versionnés)
docs/                 documentation, captures, cahier de projet
scripts/              scénario de démonstration
src/datagen/          générateur de données fictives et manifeste d'anomalies
src/ingestion/        Bronze
src/transformations/  Silver, Gold
src/quality/          règles, moteur, résultats, scores
src/governance/       catalogue, contrôles, persistance
src/monitoring/       runs, logs, indicateurs
src/incidents/        détection et cycle de vie
src/agents/           outils, raisonnement, rapports, workflow LangGraph
src/pipeline.py       orchestration (src/cli.py : ligne de commande)
tests/
```

## Limites connues

Ce qui est réel, ce qui est simulé :

- **Données et sources simulées** : CSV fictifs générés (seed fixe), pas de connecteur ERP
  ou CRM. Volumes de démonstration (quelques milliers de lignes) : aucune mesure de
  performance à l'échelle.
- **Exécution locale** : Spark en `local[*]`. Azure Data Factory, Databricks et Unity
  Catalog sont une trajectoire décrite, pas un déploiement.
- **Agent sans LLM** : raisonnement par règles explicites ; il ne diagnostique que les
  schémas connus et le dit quand aucun ne s'applique.
- **Pas d'authentification ni de rôles** : le nom saisi pour une action est tracé mais non
  vérifié. Les rôles du catalogue sont déclaratifs.
- **Suivi en SQLite** : adapté à un seul utilisateur, pas aux écritures concurrentes.
- **Lineage déclaré** en YAML, pas capturé automatiquement (OpenLineage, Unity Catalog).
- **Orchestration en ligne de commande** : pas de planificateur ; la relance d'un incident
  se lance depuis un terminal.
- **Silver sans suppression** : une clé absente d'un nouvel extrait reste en Silver.
- **Ressources** : les tests Spark demandent environ 4 Go de mémoire libre.
