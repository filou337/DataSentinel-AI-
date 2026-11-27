#!/usr/bin/env bash
# Scénario d'incident du cahier (section 7), de bout en bout, en une commande.
# Prérequis : make data && make run (état nominal).
set -euo pipefail
PY=${PY:-.venv/bin/python}
P="$PY -m src.pipeline"
FILE="${DATASENTINEL_ROOT:-.}/data/raw/crm/customers.csv"
HOLD=$(mktemp -d)

step() { printf '\n\033[1m== %s\033[0m\n' "$1"; }

step "1. L'extraction CRM n'arrive pas"
mv "$FILE" "$HOLD/"
export DATASENTINEL_RETRY_DELAY_SECONDS=${DATASENTINEL_RETRY_DELAY_SECONDS:-2}
$P run --step ingest --source crm || true
REF=$($P incidents | awk '/RUN_FAILED|ingest_crm en échec/ {print $1; exit}')
REF=${REF:-$($P incidents | awk 'NR==1 {print $1}')}

step "2. Détail de l'incident $REF"
$P incident "$REF"

step "3. L'agent investigue"
$P agent investigate "$REF"

step "4. Prise en charge, fichier redéposé, relance validée"
$P ack "$REF" --by operateur --note "fichier absent de la zone de dépôt"
mv "$HOLD/customers.csv" "$FILE"
$P rerun "$REF" --by operateur

step "5. Clôture documentée"
$P close "$REF" --by operateur --root-cause "Extraction CRM non déposée à l'heure" --resolution "Fichier redéposé, relance validée"
$P incident "$REF"

step "6. Indicateurs"
$P ops
