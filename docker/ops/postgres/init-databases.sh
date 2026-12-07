#!/usr/bin/env bash
# Bases de métadonnées des services ops (T0.7), créées au premier démarrage d'ops-postgres
# (volume vide). La base POSTGRES_DB (modelwatch) est créée par l'image elle-même.
set -euo pipefail
for db in airflow mlflow superset; do
  echo "[ops-postgres] création de la base ${db}"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -c "CREATE DATABASE ${db} OWNER \"${POSTGRES_USER}\";"
done
