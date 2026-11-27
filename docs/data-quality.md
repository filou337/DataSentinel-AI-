# Data Quality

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
