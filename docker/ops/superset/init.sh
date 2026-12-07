#!/usr/bin/env bash
# Initialisation de Superset (T0.7) : schéma des métadonnées, compte admin, rôles par défaut.
# Idempotent : relancé à chaque `up`, ne recrée pas l'admin s'il existe.
set -euo pipefail
superset db upgrade
# Si l'admin existe déjà, create-admin l'affiche et sort avec le code 0.
superset fab create-admin --username admin --firstname Admin --lastname ModelWatch \
  --email admin@modelwatch.local --password "${SUPERSET_ADMIN_PASSWORD:?SUPERSET_ADMIN_PASSWORD vide dans .env}"
superset init
echo "[superset-init] terminé"
