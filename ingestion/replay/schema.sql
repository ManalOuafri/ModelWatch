-- Table source du flux temps réel (T1.3) : trajets 2025 rejoués par ingestion/replay/replay.py,
-- capturés par Debezium (ingestion/connectors/trips_2025.json) vers le topic
-- modelwatch.public.trips_2025. Idempotent : exécuté à chaque démarrage par le service db-init.
--
-- Colonnes = colonnes brutes TLC en minuscules (renommées vers le contrat en Bronze, T1.4).
-- Horodatages sans fuseau : heure locale America/New_York, comme dans les Parquet.
-- Pas de trip_id ici : il est calculé seulement par spark/common (§2.1).

CREATE TABLE IF NOT EXISTS public.trips_2025 (
    replay_id             bigint PRIMARY KEY,  -- mois * 10^8 + rang de la ligne dans le Parquet source : stable, sert à éviter les doublons
    vendorid              integer,
    tpep_pickup_datetime  timestamp without time zone,
    tpep_dropoff_datetime timestamp without time zone,
    passenger_count       bigint,
    trip_distance         double precision,
    ratecodeid            bigint,
    store_and_fwd_flag    text,
    pulocationid          integer,
    dolocationid          integer,
    payment_type          bigint,
    fare_amount           double precision,
    extra                 double precision,
    mta_tax               double precision,
    tip_amount            double precision,
    tolls_amount          double precision,
    improvement_surcharge double precision,
    total_amount          double precision,
    congestion_surcharge  double precision,
    airport_fee           double precision,
    cbd_congestion_fee    double precision
);

-- Reprise du rejeu : max(heure d'arrivée) sans parcourir toute la table.
CREATE INDEX IF NOT EXISTS trips_2025_dropoff_idx ON public.trips_2025 (tpep_dropoff_datetime);
