# DataSentinel AI

Plateforme de démonstration Data Quality, Data Governance & DataOps : données ERP/CRM
fictives, architecture Lakehouse Bronze/Silver/Gold, contrôles qualité, catalogue,
supervision des traitements et agents IA d'investigation soumis à validation humaine.

Le cahier de projet complet est dans [`docs/cahier/`](docs/cahier/DataSentinel_AI_Cahier_de_projet.pdf).

## État d'avancement

| Sprint | Contenu | État |
|---|---|---|
| 0 – Setup | Dépôt, environnement, générateur de données fictives | ✅ |
| 1 – Data Foundation | Ingestion Bronze, Silver, Gold initiale | ⏳ |
| 2 – Data Quality | Règles, résultats, score, quarantaine | |
| 3 – Governance | Catalogue, dictionnaire, lineage | |
| 4 – DataOps | Runs, logs, incidents | |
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
make test
```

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
