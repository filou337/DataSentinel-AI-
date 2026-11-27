# DataSentinel AI : pipeline PySpark/Delta + application Streamlit dans une seule image.
# Bookworm fournit Java 17, supporté par Spark 4.2.
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps make \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PY=python \
    PYTHONPATH=/app

# Utilisateur non root ; UID aligné sur l'utilisateur hôte habituel pour les volumes montés.
ARG UID=1000
RUN useradd --create-home --uid ${UID} app
WORKDIR /app

# Dépendances d'abord : la couche est réutilisée tant que pyproject.toml ne change pas.
COPY pyproject.toml README.md ./
COPY src/__init__.py src/__init__.py
RUN pip install ".[spark,agents,app]" && pip uninstall -y datasentinel-ai

COPY --chown=app:app . .
USER app

# Télécharge les jars Delta une fois pour toutes : le conteneur tourne ensuite sans réseau.
RUN python -c "from src.common.spark import get_spark; get_spark('warmup').stop()"

EXPOSE 8501
CMD ["streamlit", "run", "app/Home.py", "--server.address=0.0.0.0", "--server.port=8501"]
