# Surchargeable : PY=python dans l'image Docker.
PY ?= .venv/bin/python

.PHONY: help install data run app demo docker runs quality governance ops incidents test test-fast clean-data

help:               ## Liste les commandes
	@grep -E '^[a-z-]+:.*## ' Makefile | sed -E 's/:[^#]*## /\t/' | expand -t 20

install:            ## Crée le venv (Python 3.11) et installe toutes les dépendances
	~/.pyenv/versions/3.11.14/bin/python -m venv .venv
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -e ".[spark,agents,app,dev]"

data:               ## Génère les CSV ERP/CRM fictifs + manifeste d'anomalies
	$(PY) -m src.datagen.generate

run:                ## Chaîne complète : ingestion, Silver, qualité, Gold, gouvernance, incidents
	$(PY) -m src.pipeline run

app:                ## Lance l'application Streamlit (http://localhost:8501)
	$(PY) -m streamlit run app/Home.py

demo:               ## Scénario d'incident CRM de bout en bout (après make data && make run)
	PY=$(PY) ./scripts/demo_incident.sh

docker:             ## Démo complète dans Docker (pipeline puis application sur :8501)
	docker compose up --build

runs:               ## Affiche les derniers runs
	$(PY) -m src.pipeline runs

quality:            ## Affiche le dernier contrôle qualité et le score
	$(PY) -m src.pipeline quality

governance:         ## Affiche les KPI et contrôles de gouvernance
	$(PY) -m src.pipeline governance

ops:                ## Indicateurs DataOps (succès, MTTD, MTTR, backlog, volumes)
	$(PY) -m src.pipeline ops

incidents:          ## Incidents actifs
	$(PY) -m src.pipeline incidents

test:               ## Lance tous les tests (dont Spark, ~11 min)
	$(PY) -m pytest

test-fast:          ## Tests sans Spark (~15 s)
	$(PY) -m pytest -m "not spark"

clean-data:         ## Supprime les données générées (garde l'arborescence)
	find data logs -type f ! -name .gitkeep -delete
