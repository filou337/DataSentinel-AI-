PY := .venv/bin/python

.PHONY: install data test clean-data

install:            ## Crée le venv (Python 3.11) et installe toutes les dépendances
	~/.pyenv/versions/3.11.14/bin/python -m venv .venv
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -e ".[spark,app,dev]"

data:               ## Génère les CSV ERP/CRM fictifs + manifeste d'anomalies
	$(PY) -m src.datagen.generate

test:               ## Lance les tests
	$(PY) -m pytest

clean-data:         ## Supprime les données générées (garde l'arborescence)
	find data logs -type f ! -name .gitkeep -delete
