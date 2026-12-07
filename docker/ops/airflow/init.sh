#!/usr/bin/env bash
# Initialisation d'Airflow (T0.7), lancée en root : droits sur logs/, base, compte admin.
# Idempotent : `db migrate` ne fait rien si la base est à jour, l'admin n'est pas recréé.
set -euo pipefail
: "${AIRFLOW_ADMIN_PASSWORD:?AIRFLOW_ADMIN_PASSWORD vide dans .env}"
: "${AIRFLOW_SECRET_KEY:?AIRFLOW_SECRET_KEY vide dans .env}"
mkdir -p /opt/airflow/logs /opt/airflow/dags
chown -R "${AIRFLOW_UID:-50000}:0" /opt/airflow/logs
airflow db migrate
# Si l'admin existe déjà, `users create` l'affiche et sort avec le code 0.
airflow users create --role Admin --username admin --firstname Admin --lastname ModelWatch \
  --email admin@modelwatch.local --password "$AIRFLOW_ADMIN_PASSWORD"
chown -R "${AIRFLOW_UID:-50000}:0" /opt/airflow/logs
echo "[airflow-init] terminé"
