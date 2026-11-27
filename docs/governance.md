# Data Governance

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
