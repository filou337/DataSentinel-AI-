# Application Streamlit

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

## Thème « relevé de terrain »

Configuré dans `.streamlit/config.toml`, complété par `inject_style()` (`app/common.py`).

| Rôle | Valeur |
|---|---|
| Texte, barre latérale | anthracite `#424340` |
| Boutons, éléments actifs | sauge `#606C5A` |
| Bordures, filets des indicateurs | lichen `#B0B9A8` |
| Fond des hypothèses de l'agent | brume `#B8CBD0` |
| Fond principal | papier `#F4F5F1`, grain très léger |
| Barre latérale | anthracite, texture de courbes de niveau |
| Titres | Sentient (Fontshare), serif |
| Texte et chiffres | Switzer (Fontshare), chiffres tabulaires |

Les polices sont chargées depuis le CDN de Fontshare (licence ITF Free Font License),
sans copie dans le dépôt ; sans réseau, l'application retombe sur les polices système.

Les couleurs de séries des graphiques, sauge foncé `#4A7629` et bleu brume `#2F95C0`, sont
les teintes de la palette saturées jusqu'à passer le validateur de la skill dataviz
(luminosité, chroma, séparation pour les daltoniens, contraste) : la palette d'interface,
volontairement désaturée, échoue au seuil de chroma et se lirait comme du gris. Les couleurs
de statut (vert, orange, rouge) restent réservées aux statuts, toujours avec icône et libellé.
