# DataSentinel AI

[![CI](https://github.com/filou337/DataSentinel-AI-/actions/workflows/ci.yml/badge.svg)](https://github.com/filou337/DataSentinel-AI-/actions/workflows/ci.yml)
![Python 3.11](https://img.shields.io/badge/python-3.11-424340)
![PySpark 4.2 + Delta 4.4](https://img.shields.io/badge/PySpark%204.2-Delta%204.4-606C5A)
![LangGraph](https://img.shields.io/badge/agents-LangGraph-B0B9A8)

**Une plateforme qui surveille la fiabilité d'une chaîne de données de bout en bout :
qualité, gouvernance, exploitation, et des agents IA qui aident à investiguer sans jamais
agir à la place d'un humain.**

<p align="center">
  <img src="docs/assets/flow.svg" alt="Le trajet d'une donnée : les lignes conformes vont jusqu'au pilotage, les lignes en anomalie sont détournées vers la quarantaine où l'agent les examine" width="100%">
</p>

## Le but du projet

Dans une entreprise, les données clients, commandes et produits vivent dans plusieurs
applications : un ERP pour les commandes, un CRM pour les clients. Un pipeline peut
**réussir techniquement et produire quand même des chiffres faux** : un fichier arrive en
retard, un client manque, une quantité est négative, et le tableau de bord du lundi matin
affiche un chiffre d'affaires que personne ne devrait croire.

DataSentinel AI montre comment rendre ces problèmes **visibles, traçables et actionnables** :

1. **Détecter** : des règles qualité déterministes contrôlent chaque ligne. Celles qui
   échouent partent en quarantaine, avec leur motif, au lieu de polluer les indicateurs.
2. **Comprendre** : un catalogue et un lineage relient chaque indicateur à ses tables et à
   ses fichiers sources. On sait d'où vient un chiffre et qui en est responsable.
3. **Réagir** : chaque échec ouvre un incident, suivi jusqu'à sa clôture documentée, avec
   ses délais de détection (MTTD) et de résolution (MTTR).
4. **Investiguer** : un agent IA rassemble les faits, propose des hypothèses et des actions.
   Il cite ses sources, ne modifie rien, et chaque action passe par une validation humaine.

C'est un **projet portfolio** construit pour un poste d'ingénieur data orienté MCO,
Databricks et DataOps : il fonctionne en local, et chaque brique a son équivalent Azure
(Data Factory, Databricks, Unity Catalog), décrit dans [l'architecture](docs/architecture.md).

## L'histoire racontée par les données

Les données sont fictives mais le scénario est réaliste. L'extraction CRM est arrivée avec
72 h de retard : sa dernière mise à jour date de 73,5 h, pour un délai attendu de 24 h. Côté
ERP, 60 commandes référencent donc des clients que le CRM ne connaît pas encore.

| Ce que fait la plateforme | Où le voir |
|---|---|
| La règle `ORDER_CUSTOMER_EXISTS` isole les 60 commandes en quarantaine | page Qualité |
| Le chiffre d'affaires est calculé sans elles | page Vue d'ensemble |
| Le lineage relie ce chiffre au fichier CRM en retard | page Lineage |
| Deux incidents s'ouvrent : commandes orphelines et fraîcheur CRM | page Supervision DataOps |
| L'agent relie les deux et conclut à une désynchronisation ERP/CRM (confiance haute) | page Investigation IA |
| Un opérateur valide, redépose le fichier, relance : l'incident se résout | `make demo` |

## Visite de l'application

<p align="center">
  <img src="docs/assets/tour.gif" alt="Visite animée : vue d'ensemble, qualité, lineage, supervision DataOps, investigation IA, catalogue" width="100%">
</p>

Huit pages Streamlit : vue d'ensemble, sources, qualité, catalogue, lineage, gouvernance,
supervision DataOps et investigation IA. Sur cette dernière, les **faits mesurés**, les
**hypothèses à confirmer** et les **actions proposées** sont visuellement distincts.

| Investigation IA | Lineage |
|---|---|
| ![Investigation](docs/screenshots/investigation.png) | ![Lineage](docs/screenshots/lineage.png) |

Toutes les captures : [docs/screenshots](docs/screenshots).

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
| Interface | Streamlit, Plotly, lecture Delta par deltalake (sans Spark), polices Fontshare |
| Industrialisation | pytest, Docker, GitHub Actions |

Détails et choix techniques : [docs/architecture.md](docs/architecture.md).

## Principes de conception

- **L'IA ne remplace pas les règles.** Les contrôles critiques sont déterministes ; l'agent
  lit leurs résultats et ne peut rien modifier.
- **Tout est traçable.** Chaque ligne porte son run et son fichier d'origine, chaque
  résultat sa version de règle, chaque fait de l'agent ses sources.
- **Rejouer ne casse rien.** Relancer le pipeline n'écrit rien de plus ; les contrôles de
  date utilisent l'heure du lot, pas l'heure d'exécution.
- **La documentation ne peut pas mentir.** Le catalogue est comparé au schéma réel des
  tables : une colonne non documentée fait échouer un contrôle.
- **Un humain décide.** Toute remédiation exige une validation ; toute clôture d'incident,
  une cause racine.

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
| [Application](docs/app.md) | pages, filtres, actions opérateur, thème |
| [Cahier de projet](docs/cahier/DataSentinel_AI_Cahier_de_projet.pdf) | vision et périmètre initiaux |

## Tests

```bash
make test-fast      # ~15 s, sans Spark
make test           # ~10 min, tests Spark + Delta inclus (JDK 17 requis)
```

87 tests, dont : chaque règle qualité retrouve exactement les anomalies injectées ;
relancer le pipeline n'écrit rien de plus ; le scénario CRM complet (échec, incident,
relance, vérification, clôture) ; l'agent pose le bon diagnostic sur les données réelles ;
le garde-fou refuse un rapport non sourcé ; les contrôles de date donnent le même résultat
dans tous les fuseaux horaires ; chaque page Streamlit s'affiche, même sans données.
La CI exécute les tests rapides, les tests Spark et la construction de l'image Docker.

## Structure

```
app/                  Streamlit : Home.py (navigation, filtres, thème) et pages/
config/               datasets, règles qualité, catalogue, lineage, glossaire, supervision
data/                 raw, bronze, silver, quarantine, gold (générés, non versionnés)
docs/                 documentation, captures, animations, cahier de projet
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
