# DataOps et gestion des incidents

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
