# Agents IA d'investigation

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
