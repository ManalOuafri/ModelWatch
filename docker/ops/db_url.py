"""Affiche l'URL SQLAlchemy d'une base d'ops-postgres, construite depuis .env (T0.7).

Le mot de passe est encodé pour l'URL : il peut contenir @, :, / ou %.
Utilisé par Airflow (AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD) et MLflow.
    python /opt/ops/db_url.py <base> [pilote]   ex. python /opt/ops/db_url.py airflow
"""

import os
import sys
from urllib.parse import quote

db = sys.argv[1]
driver = sys.argv[2] if len(sys.argv) > 2 else "postgresql+psycopg2"
user = quote(os.environ["POSTGRES_USER"], safe="")
password = quote(os.environ["POSTGRES_PASSWORD"], safe="")
host = os.environ.get("OPS_POSTGRES_HOST", "ops-postgres")
# Sans retour à la ligne : Airflow (…_CMD) garde la sortie telle quelle, « airflow\n » serait le nom de la base.
sys.stdout.write(f"{driver}://{user}:{password}@{host}:5432/{db}")
