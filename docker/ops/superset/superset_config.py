"""Configuration Superset (T0.7), montée dans /app/pythonpath/ : lue automatiquement.

Secrets lus depuis .env (jamais dans Git) : SUPERSET_SECRET_KEY, POSTGRES_USER, POSTGRES_PASSWORD.
"""

import os
from urllib.parse import quote

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

SQLALCHEMY_DATABASE_URI = "postgresql+psycopg2://{}:{}@{}:5432/superset".format(
    quote(os.environ["POSTGRES_USER"], safe=""),
    quote(os.environ["POSTGRES_PASSWORD"], safe=""),
    os.environ.get("OPS_POSTGRES_HOST", "ops-postgres"),
)

# Données NYC : heure locale de New York (§2.1).
DEFAULT_TIMEZONE = "America/New_York"

# Pas de cache externe (Redis) en local : cache en mémoire, suffisant pour la démo.
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
DATA_CACHE_CONFIG = CACHE_CONFIG

FEATURE_FLAGS = {"DASHBOARD_RBAC": True}  # droits par dashboard (rôles, T2.10)
