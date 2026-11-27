# Sources de données (fictives)

Toutes les données sont générées par `src/datagen/generate.py` (seed 42, date de référence
2026-11-27 06:00). Aucune donnée personnelle réelle : noms tirés de listes, emails en
`@example.com`, téléphones aléatoires.

## ERP (référentiel des commandes et produits)

### `data/raw/erp/orders.csv` (3 000 lignes)

| Colonne | Type | Description |
|---|---|---|
| order_id | STRING | Identifiant de commande (`O000001`). Clé métier. |
| customer_id | STRING | Référence client, doit exister dans `crm/customers`. |
| product_id | STRING | Référence produit, doit exister dans `erp/products`. |
| order_date | DATE (`YYYY-MM-DD`) | Date de commande, jamais dans le futur. |
| quantity | INT | Quantité commandée, > 0. |
| unit_price | DECIMAL(10,2) | Prix unitaire appliqué, > 0. |
| order_status | STRING | CREATED, VALIDATED, SHIPPED, DELIVERED, CANCELLED. |

### `data/raw/erp/products.csv` (50 lignes)

| Colonne | Type | Description |
|---|---|---|
| product_id | STRING | Identifiant produit (`P0001`). Clé métier. |
| product_name | STRING | Libellé. |
| category | STRING | Matériaux, Outillage, Équipement, Consommables, Sécurité. |
| list_price | DECIMAL(10,2) | Prix catalogue, dans la plage de sa catégorie (`CATEGORIES` dans le générateur). |

## CRM (référentiel client)

### `data/raw/crm/customers.csv` (508 lignes)

| Colonne | Type | Description |
|---|---|---|
| customer_id | STRING | Identifiant client (`C00001`). Clé métier. |
| full_name | STRING | Nom complet (personnel, fictif). |
| email | STRING | Email de contact (personnel, fictif), unique. |
| phone | STRING | Téléphone (personnel, fictif). |
| city | STRING | Ville. |
| created_at | TIMESTAMP | Création de la fiche. Colonne ajoutée par rapport au cahier, pour tester `updated_at >= created_at`. |
| updated_at | TIMESTAMP | Dernière mise à jour. |

### `data/raw/crm/leads.csv` (400 lignes)

| Colonne | Type | Description |
|---|---|---|
| lead_id | STRING | Identifiant prospect (`L00001`). Clé métier. |
| email | STRING | Email (personnel, fictif). |
| lead_status | STRING | NEW, CONTACTED, QUALIFIED, LOST, CONVERTED. |
| source | STRING | website, salon, partner, phone, linkedin. |
| created_at | TIMESTAMP | Date de création, jamais dans le futur. |

## Métadonnées d'extraction

`data/raw/extract_metadata.json` donne l'heure d'extraction de chaque source.
L'ERP est extrait à la date de référence ; le CRM 72 h plus tôt, alors que son SLA est de 24 h.

## Anomalies injectées

Le détail (clés concernées) est dans `data/raw/anomalies_manifest.json`. Les tests de
`tests/test_datagen.py` vérifient que le manifeste correspond exactement aux CSV.

| Anomalie | Dataset.colonne | Nb | Détail |
|---|---|---|---|
| MISSING_VALUE | crm_customers.email | 8 | |
| INVALID_FORMAT | crm_customers.email | 6 | |
| TEMPORAL_INCONSISTENCY | crm_customers.updated_at | 5 | updated_at < created_at |
| DUPLICATE | crm_customers.email | 10 | 5 paires : même email, identifiants différents |
| DUPLICATE | crm_customers.customer_id | 3 | ligne extraite deux fois à l'identique |
| MISSING_VALUE | erp_products.category | 3 | |
| OUT_OF_RANGE | erp_products.list_price | 2 | prix hors plage de la catégorie |
| ORPHAN_REFERENCE | erp_orders.customer_id | 60 | scénario principal : client créé après l'extraction CRM |
| ORPHAN_REFERENCE | erp_orders.product_id | 5 | produit inconnu |
| MISSING_VALUE | erp_orders.order_date | 10 | |
| INVALID_VALUE | erp_orders.quantity | 8 | quantité négative |
| INVALID_VALUE | erp_orders.unit_price | 6 | prix ≤ 0 |
| TEMPORAL_INCONSISTENCY | erp_orders.order_date | 7 | date dans le futur |
| INVALID_FORMAT | crm_leads.email | 5 | |
| TEMPORAL_INCONSISTENCY | crm_leads.created_at | 4 | date dans le futur |
| FRESHNESS | crm (extraction) | — | extraction à J-3, SLA 24 h |

**Ordre de contrôle attendu :** les doublons d'email se mesurent *après* dédoublonnage
exact sur `customer_id` (sinon les 3 lignes dupliquées comptent aussi comme doublons
d'email). Les emails vides ne sont pas considérés comme des doublons.

**Scénario de démonstration :** les 60 commandes orphelines datent des 3 derniers jours et
référencent 25 clients créés après l'extraction CRM. Combinées à l'anomalie de fraîcheur,
elles permettent à l'agent de proposer l'hypothèse « désynchronisation ERP/CRM ».
