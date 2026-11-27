# Guide de démonstration (10 minutes)

Objectif : montrer une chaîne de données fiable de bout en bout, de l'anomalie à sa
résolution documentée, en distinguant ce qui est mesuré, ce qui est supposé et ce qui
est décidé par un humain.

## Préparation (avant l'entretien)

```bash
make clean-data && make data && make run   # état nominal, ~2 min
make app                                   # http://localhost:8501
```

Après `make run`, deux incidents sont ouverts : **INC-0001** (dernière mise à jour du CRM il y a 73,5 h, SLA 24 h)
et **INC-0002** (60 commandes référencent des clients inconnus du CRM).

## Déroulé

**1. Vue d'ensemble (1 min).** Score qualité 91,2, gouvernance 100 %, deux incidents.
Le chiffre d'affaires n'inclut que des commandes contrôlées : les lignes en quarantaine
sont exclues. Message : *le pipeline a réussi techniquement, mais les données ne sont pas
toutes fiables, et c'est visible.*

**2. Qualité (2 min).** Trois scores qui ne disent pas la même chose (11,8 % de règles
réussies contre 91,2 de score pondéré) : expliquer pourquoi le score simple trompe.
Ouvrir `ORDER_CUSTOMER_EXISTS` : définition, version, responsable, exemples, et les 60
lignes en quarantaine. Les colonnes personnelles sont masquées par défaut.

**3. Lineage (1 min).** `gold.sales_daily` en amont : on remonte jusqu'à
`raw.crm.customers` en passant par la quarantaine. Un retard CRM finit donc par modifier
le chiffre d'affaires.

**4. Investigation IA (2 min).** Sur INC-0002, lancer l'agent. Lire les trois colonnes :
- faits mesurés, chacun avec ses sources (run, résultat de règle, arête de lineage) ;
- une hypothèse de confiance haute : désynchronisation ERP/CRM, appuyée par la fraîcheur
  CRM, le lineage et l'historique ;
- des actions : vérifications en lecture seule, remédiations sous validation humaine.
Valider le rapport : rien ne s'exécute, l'opérateur garde la main.

**5. Incident de bout en bout (3 min).** Dans un terminal :

```bash
make demo
```

Le script retire le fichier CRM, l'ingestion échoue après 2 relances, l'incident s'ouvre,
l'agent l'analyse, l'opérateur le prend en charge, redépose le fichier, valide la relance
(qui rejoue les contrôles aval), puis clôture avec une cause racine. Montrer ensuite la
chronologie dans **Supervision DataOps** et les indicateurs (MTTD, MTTR).

**6. Conclusion (1 min).** Ce qui est réel, ce qui est simulé, et la trajectoire Azure
(voir [architecture](architecture.md)). Limites assumées : voir le README.

## Questions probables

| Question | Réponse courte |
|---|---|
| Pourquoi pas de LLM ? | Le cahier l'impose après des outils fiables. Le raisonnement est isolé et soumis à un garde-fou qui vaudra aussi pour un LLM. |
| Que se passe-t-il si on relance deux fois ? | Rien de plus : Bronze ignore le fichier déjà ingéré, Silver fait un MERGE, Gold est recalculée. Un test le vérifie. |
| Comment savez-vous que les règles sont justes ? | Le générateur consigne chaque anomalie injectée ; les tests vérifient que chaque règle retrouve exactement ces lignes. |
| Et en production ? | ADF pour l'orchestration, Databricks pour les traitements, Unity Catalog pour le catalogue et les accès. Le tableau de correspondance est dans l'architecture. |
| Qui peut valider ? | Aujourd'hui, n'importe qui saisit un nom : pas d'authentification. En production, ce serait lié à l'identité et aux rôles. |
