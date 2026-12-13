# Image du rejeu 2025 (T1.3) : Python + pyarrow (lecture Parquet) + psycopg (insertion PostgreSQL).
# Versions : D-01 dans tasks.md. Le code et data/raw/ viennent du repo monté (docker/compose.core.yml).
FROM python:3.11.16-slim-bookworm

RUN pip install --no-cache-dir pyarrow==19.0.1 "psycopg[binary]==3.3.10"

ENV PYTHONUNBUFFERED=1
WORKDIR /opt/modelwatch
USER nobody
CMD ["python", "ingestion/replay/replay.py"]
