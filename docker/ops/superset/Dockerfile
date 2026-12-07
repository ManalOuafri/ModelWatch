# Superset 4.1.4 (D-01) + pilote PostgreSQL (métadonnées dans ops-postgres, et plus tard serving).
FROM apache/superset:4.1.4
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
USER superset
