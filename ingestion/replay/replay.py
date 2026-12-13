"""Rejeu des trajets 2025 dans PostgreSQL à un rythme accéléré (T1.3, D-02).

Chaque trajet est inséré dans public.trips_2025 quand l'horloge simulée atteint son heure
d'arrivée (un trajet est enregistré quand il se termine). Debezium capture ensuite les
insertions vers Kafka (ingestion/connectors/trips_2025.json).

    horloge simulée = point de départ + temps réel écoulé × REPLAY_SPEEDUP

Réglages (variables d'environnement, voir .env.example) :
    REPLAY_SPEEDUP      facteur d'accélération (défaut 600 : 1 h de données en 6 s)
    REPLAY_SAMPLE_RATE  part des trajets rejoués, sélection déterministe (défaut 0.15)
    REPLAY_START        heure simulée de départ, ex. 2025-01-15T08:00:00 (défaut : début des données)
    REPLAY_FILES        motif des Parquet sources (défaut data/raw/yellow_tripdata_2025-*.parquet)
    REPLAY_TICK_SECONDS intervalle entre deux lots d'insertion (défaut 1)
    POSTGRES_HOST/PORT/USER/PASSWORD/DB

Arrêt et reprise sans doublon : replay_id (mois * 10^8 + rang dans le Parquet) est la clé
primaire, les insertions font ON CONFLICT DO NOTHING, et au redémarrage le rejeu repart de
max(heure d'arrivée) déjà en base. Aucun état n'est stocké ailleurs que dans la table.

Pas de trip_id ici : il est calculé seulement par spark/common (§2.1 du contrat).
"""

from __future__ import annotations

import bisect
import glob
import os
import re
import signal
import sys
import time
from datetime import datetime, timedelta

import psycopg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# Colonnes de public.trips_2025 (ingestion/replay/schema.sql), dans l'ordre de la table.
# Clé = nom dans le Parquet TLC, valeur = nom en base (minuscules).
SOURCE_COLUMNS = {
    "VendorID": "vendorid",
    "tpep_pickup_datetime": "tpep_pickup_datetime",
    "tpep_dropoff_datetime": "tpep_dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "RatecodeID": "ratecodeid",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "PULocationID": "pulocationid",
    "DOLocationID": "dolocationid",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "Airport_fee": "airport_fee",
    "cbd_congestion_fee": "cbd_congestion_fee",
}
DB_COLUMNS = ["replay_id", *SOURCE_COLUMNS.values()]

ROWS_PER_MONTH = 10**8  # replay_id = aaaamm * 10^8 + rang : un mois TLC fait ~3,5 M de lignes
HASH_MULTIPLIER = 11400714819323198485  # 2^64 / nombre d'or (hachage de Fibonacci)
HASH_BITS = 24
INSERT_CHUNK = 1_000  # commit par lot : un arrêt entre deux lots ne perd rien (reprise + ON CONFLICT)
LOG_EVERY_SECONDS = 30

INSERT_SQL = (
    f"INSERT INTO public.trips_2025 ({', '.join(DB_COLUMNS)}) "
    f"VALUES ({', '.join(['%s'] * len(DB_COLUMNS))}) "
    "ON CONFLICT (replay_id) DO NOTHING"
)

_stop_requested = False


def log(message: str) -> None:
    print(f"[replay] {message}", flush=True)


def _request_stop(signum, _frame) -> None:
    global _stop_requested
    _stop_requested = True
    log(f"signal {signum} reçu : arrêt après le lot en cours")


# --- Configuration -----------------------------------------------------------------------

def env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    return float(raw) if raw else default


def read_config() -> dict:
    speedup = env_float("REPLAY_SPEEDUP", 600.0)
    rate = env_float("REPLAY_SAMPLE_RATE", 0.15)
    tick = env_float("REPLAY_TICK_SECONDS", 1.0)
    if speedup <= 0:
        raise ValueError(f"REPLAY_SPEEDUP doit être > 0 (reçu {speedup})")
    if not 0 < rate <= 1:
        raise ValueError(f"REPLAY_SAMPLE_RATE doit être dans ]0, 1] (reçu {rate})")
    if tick <= 0:
        raise ValueError(f"REPLAY_TICK_SECONDS doit être > 0 (reçu {tick})")
    start_raw = os.environ.get("REPLAY_START", "").strip()
    return {
        "speedup": speedup,
        "rate": rate,
        "tick": tick,
        "start": datetime.fromisoformat(start_raw) if start_raw else None,
        "files": os.environ.get("REPLAY_FILES", "data/raw/yellow_tripdata_2025-*.parquet"),
    }


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        application_name="modelwatch-replay",
    )


# --- Lecture et échantillonnage ------------------------------------------------------------

def month_of(path: str) -> tuple[int, int]:
    match = re.search(r"(\d{4})-(\d{2})\.parquet$", path)
    if not match:
        raise ValueError(f"nom de fichier sans aaaa-mm : {path}")
    return int(match.group(1)), int(match.group(2))


def sample_mask(ids: pa.Array, rate: float) -> pa.Array:
    """Sélection déterministe : hachage de Fibonacci de replay_id, garde les `rate` premiers %."""
    hashed = pc.multiply(ids, pa.scalar(HASH_MULTIPLIER, pa.uint64()))  # débordement voulu (mod 2^64)
    top_bits = pc.shift_right(hashed, pa.scalar(64 - HASH_BITS, pa.uint64()))
    return pc.less(top_bits, pa.scalar(int(rate * 2**HASH_BITS), pa.uint64()))


def load_sample(path: str, rate: float) -> pa.Table:
    """Lit un Parquet par lots et ne garde que l'échantillon, avec replay_id en première colonne."""
    year, month = month_of(path)
    base = (year * 100 + month) * ROWS_PER_MONTH
    parquet = pq.ParquetFile(path)
    missing = set(SOURCE_COLUMNS) - set(parquet.schema_arrow.names)
    if missing:
        raise ValueError(f"{path} : colonnes absentes {sorted(missing)}")
    if parquet.metadata.num_rows >= ROWS_PER_MONTH:
        raise ValueError(f"{path} : trop de lignes pour le schéma de replay_id")

    kept, offset = [], 0
    for batch in parquet.iter_batches(batch_size=500_000, columns=list(SOURCE_COLUMNS)):
        ids = pa.array(range(base + offset, base + offset + batch.num_rows), pa.uint64())
        offset += batch.num_rows
        mask = sample_mask(ids, rate)
        table = pa.Table.from_batches([batch]).rename_columns(list(SOURCE_COLUMNS.values()))
        table = table.add_column(0, "replay_id", ids.cast(pa.int64()))
        kept.append(table.filter(mask))
    sample = pa.concat_tables(kept)
    log(f"{os.path.basename(path)} : {sample.num_rows} / {offset} lignes gardées")
    return sample


def data_window(paths: list[str]) -> tuple[datetime, datetime]:
    """Fenêtre des données = mois couverts par les fichiers : [1er du premier mois, 1er du mois suivant le dernier[."""
    months = sorted(month_of(p) for p in paths)
    (y0, m0), (y1, m1) = months[0], months[-1]
    end = datetime(y1 + 1, 1, 1) if m1 == 12 else datetime(y1, m1 + 1, 1)
    return datetime(y0, m0, 1), end


def build_schedule(paths: list[str], rate: float) -> tuple[pa.Table, list[datetime]]:
    """Échantillon trié par heure d'arrivée, et la liste des heures d'insertion simulées.

    L'heure d'insertion est l'heure d'arrivée ramenée dans la fenêtre des données : un trajet
    aberrant (2008, 2026, arrivée nulle) est inséré au début ou à la fin, sans être modifié,
    pour que Silver puisse le rejeter (règle date_hors_periode).
    """
    start, end = data_window(paths)
    table = pa.concat_tables([load_sample(p, rate) for p in paths])
    dropoff = table["tpep_dropoff_datetime"]
    lo = pa.scalar(start, dropoff.type)
    hi = pa.scalar(end, dropoff.type)
    key = pc.min_element_wise(pc.max_element_wise(pc.fill_null(dropoff, lo), lo), hi)
    table = table.append_column("_key", key).sort_by([("_key", "ascending"), ("replay_id", "ascending")])
    keys = table["_key"].to_pylist()
    return table.drop_columns(["_key"]), keys


# --- Insertion -----------------------------------------------------------------------------

def resume_point(conn: psycopg.Connection) -> datetime | None:
    with conn.cursor() as cur:
        cur.execute("SELECT max(tpep_dropoff_datetime) FROM public.trips_2025")
        return cur.fetchone()[0]


def insert_rows(conn: psycopg.Connection, table: pa.Table) -> tuple[int, int]:
    """Insère une tranche par lots commités ; retourne (lignes lues, lignes vraiment ajoutées).

    S'arrête entre deux lots si un arrêt est demandé : le reste sera repris au redémarrage.
    """
    done = added = 0
    while done < table.num_rows and not _stop_requested:
        chunk = table.slice(done, INSERT_CHUNK)
        rows = list(zip(*(column.to_pylist() for column in chunk.columns)))
        with conn.cursor() as cur:
            cur.executemany(INSERT_SQL, rows)
            added += max(cur.rowcount, 0)
        conn.commit()
        done += chunk.num_rows
    return done, added


def run() -> int:
    config = read_config()
    paths = sorted(glob.glob(config["files"]))
    if not paths:
        raise FileNotFoundError(f"aucun Parquet pour {config['files']} (lancer scripts/download_data.sh)")

    log(f"fichiers : {[os.path.basename(p) for p in paths]} · échantillon {config['rate']:.0%} · ×{config['speedup']:g}")
    table, keys = build_schedule(paths, config["rate"])
    if not keys:
        log("échantillon vide, rien à rejouer")
        return 0

    with connect() as conn:
        already = resume_point(conn)
        window_start, window_end = data_window(paths)
        candidates = [keys[0]]
        if config["start"]:
            candidates.append(config["start"])
        if already:
            # Même ramenage que build_schedule ; on repart de la dernière heure insérée (incluse) :
            # les lignes de cette minute déjà en base sont ignorées par ON CONFLICT.
            candidates.append(min(max(already, window_start), window_end))
            log(f"reprise : dernière arrivée en base {already}")
        sim_start = max(candidates)
        index = bisect.bisect_left(keys, sim_start)
        log(f"départ simulé {sim_start} · {len(keys) - index} trajets à rejouer (sur {len(keys)})")

        t0 = time.monotonic()
        last_log, inserted = t0, 0
        while index < len(keys) and not _stop_requested:
            elapsed = time.monotonic() - t0
            sim_now = sim_start + timedelta(seconds=elapsed * config["speedup"])
            due = bisect.bisect_right(keys, sim_now)
            if due > index:
                done, added = insert_rows(conn, table.slice(index, due - index))
                index += done
                inserted += added
            now = time.monotonic()
            if now - last_log >= LOG_EVERY_SECONDS:
                log(f"heure simulée {sim_now:%Y-%m-%d %H:%M} · {inserted} insérés · {len(keys) - index} restants")
                last_log = now
            time.sleep(config["tick"])

    log(f"{'arrêt demandé' if _stop_requested else 'rejeu terminé'} : {inserted} trajets insérés")
    return 0


def main() -> int:
    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)
    try:
        return run()
    except Exception as error:  # code ≠ 0 pour Docker / Airflow (§2.4)
        log(f"ERREUR : {type(error).__name__}: {error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
