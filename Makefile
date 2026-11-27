PY := .venv/bin/python

.PHONY: install data run runs quality test test-fast clean-data

install:            ## Crée le venv (Python 3.11) et installe toutes les dépendances
	~/.pyenv/versions/3.11.14/bin/python -m venv .venv
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -e ".[spark,app,dev]"

data:               ## Génère les CSV ERP/CRM fictifs + manifeste d'anomalies
	$(PY) -m src.datagen.generate

run:                ## Exécute Bronze -> Silver -> Gold (ERP + CRM)
	$(PY) -m src.pipeline run

runs:               ## Affiche les derniers runs
	$(PY) -m src.pipeline runs

quality:            ## Affiche le dernier contrôle qualité et le score
	$(PY) -m src.pipeline quality

test:               ## Lance tous les tests (dont Spark, ~6 min)
	$(PY) -m pytest

test-fast:          ## Tests sans Spark (quelques secondes)
	$(PY) -m pytest -m "not spark"

clean-data:         ## Supprime les données générées (garde l'arborescence)
	find data logs -type f ! -name .gitkeep -delete
