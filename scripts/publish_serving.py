"""Publication gold.* → PostgreSQL serving.* (bloc S, T1.10 + T2.10).

Ce que fait le script, dans cet ordre (idempotent : relancer donne le même état) :
  1. lit gold.monitoring_hourly, gold.model_versions et gold.predictions (Delta) au format du
     contrat (check_schema), depuis la source choisie (--source) ;
  2. copie dans la base `modelwatch` d'ops-postgres, schéma `serving` :
       serving.zones               référentiel des 265 zones (dim.zones, sinon le CSV TLC)
       serving.model_versions      copie de gold.model_versions
       serving.monitoring_hourly   copie de gold.monitoring_hourly
       serving.predictions_minute  agrégat de gold.predictions par minute de départ × version
                                   (toutes zones : aucune ligne par trajet ne quitte le lakehouse)
       serving.scoring_activity    trajets scorés par minute de scoring (activité du pipeline)
       serving.predictions_hourly  agrégat heure × version (MAE et biais, toutes zones)
       serving.quality_daily       trajets valides (silver.trips) et rejetés (quarantaine) par jour × chemin
       serving.quality_reasons     lignes en quarantaine par chemin × règle
       serving.freshness           dernier trajet reçu et dernière ingestion par chemin
       serving.quality_checks      derniers résultats Great Expectations (une ligne par expectation)
     Les tables sont vidées puis remplies (TRUNCATE + INSERT) : les vues restent en place ;
  3. (re)crée les vues des dashboards, qui masquent les cellules de moins de 10 trajets (RGPD) :
       serving.v_monitoring_zone, v_kpi_hourly, v_kpi_daily, v_alerts, v_predictions_minute,
       v_scoring_activity, v_model_versions, v_predictions_hourly, v_quality_daily, v_quality_reasons,
       v_freshness, v_quality_checks ;
  4. crée les rôles (T2.10) et leurs droits, puis vérifie que le rôle lecture ne voit que les vues :
       mw_ingestion  écriture dans serving (jobs de publication)
       mw_analyste   lecture de serving (tables + vues)
       mw_lecture    lecture des vues masquées v_* seulement (Superset, Grafana)
     Mots de passe : PG_ROLE_INGESTION_PASSWORD, PG_ROLE_ANALYSTE_PASSWORD, PG_ROLE_LECTURE_PASSWORD
     (.env). Un mot de passe vide → rôle non créé (message d'avertissement).

Lancement (le socle et le compose ops démarrés, réseau `modelwatch`) :
    docker compose -f docker/compose.core.yml exec spark-master spark-submit scripts/publish_serving.py
    ... spark-submit scripts/publish_serving.py --source mock      # tables de test de T0.8
Options : --source auto|gold|dev|sample|mock (auto = gold si elle existe, sinon dev, sample, mock),
          --skip-roles, --min-trips (seuil de masquage, 10 par défaut).
Connexion : SERVING_PG_HOST (ops-postgres), SERVING_PG_PORT (5432), SERVING_PG_DB (modelwatch),
            POSTGRES_USER / POSTGRES_PASSWORD (administrateur d'ops-postgres).
Code de sortie ≠ 0 en cas d'erreur (règle du §2.4).
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import TimestampType  # noqa: E402

from spark.common.contracts import check_schema, lakehouse_root, table_path  # noqa: E402
from spark.common.session import get_spark, require_timezone  # noqa: E402

TABLES = ("gold.monitoring_hourly", "gold.model_versions", "gold.predictions")
SOURCES = ("gold", "dev", "sample", "mock")
ALERT_FACTOR = 1.3  # D-06 : seuil = MAE de test de la version × 1,3

ROLES = {  # rôle -> variable d'environnement du mot de passe
    "mw_ingestion": "PG_ROLE_INGESTION_PASSWORD",
    "mw_analyste": "PG_ROLE_ANALYSTE_PASSWORD",
    "mw_lecture": "PG_ROLE_LECTURE_PASSWORD",
}


# ----------------------------------------------------------------------------- lecture
def source_path(table: str, source: str) -> str:
    if source == "gold":
        return table_path(table)
    layer, name = table.split(".")
    return f"{lakehouse_root()}/{source}/{layer}_{name}"


def is_delta(path: str) -> bool:
    return os.path.isdir(os.path.join(path, "_delta_log"))


def resolve_source(requested: str) -> str:
    candidates = SOURCES if requested == "auto" else (requested,)
    for src in candidates:
        # gold.predictions peut manquer (ex. dev partiel) : la source est retenue si le monitoring existe.
        if is_delta(source_path("gold.monitoring_hourly", src)) and is_delta(source_path("gold.model_versions", src)):
            return src
    raise SystemExit(
        f"aucune table gold.monitoring_hourly + gold.model_versions trouvée pour --source {requested} "
        f"sous {lakehouse_root()} (générer les tables de test : spark-submit scripts/mock_gold.py)"
    )


def read_table(spark: SparkSession, table: str, source: str) -> DataFrame | None:
    path = source_path(table, source)
    if not is_delta(path):
        print(f"[publish] {table} absente ({path}) : ignorée")
        return None
    df = check_schema(spark.read.format("delta").load(path), table)
    print(f"[publish] {table} ← {path}")
    return df


def read_zones(spark: SparkSession) -> DataFrame:
    path = table_path("dim.zones")
    if is_delta(path):
        return check_schema(spark.read.format("delta").load(path), "dim.zones")
    csv = os.path.join(os.environ.get("MODELWATCH_HOME", "."), "data", "raw", "taxi_zone_lookup.csv")
    if not os.path.isfile(csv):
        csv = os.path.join("data", "raw", "taxi_zone_lookup.csv")
    print(f"[publish] dim.zones absente : zones lues dans {csv}")
    return spark.read.option("header", True).csv(csv).select(
        F.col("LocationID").cast("int").alias("zone_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        F.col("service_zone").alias("service_zone"),
    )


def to_wall_clock(df: DataFrame) -> DataFrame:
    """Timestamps → TIMESTAMP_NTZ : PostgreSQL reçoit l'heure locale de New York telle quelle
    (colonne `timestamp without time zone`), sans décalage lié au fuseau de la JVM."""
    for f in df.schema.fields:
        if isinstance(f.dataType, TimestampType):
            df = df.withColumn(f.name, F.col(f.name).cast("timestamp_ntz"))
    return df


# ----------------------------------------------------------------------------- qualité des données
def quality_tables(spark: SparkSession) -> tuple[DataFrame, DataFrame, DataFrame]:
    """silver.trips + quarantaine -> (quality_daily, quality_reasons, freshness). Tables vides si absentes."""
    silver_path = table_path("silver.trips")
    quar_path = f"{lakehouse_root()}/silver/quarantine"
    empty_daily = spark.createDataFrame([], "day date, source string, n_valid long, n_rejected long")
    empty_reasons = spark.createDataFrame([], "source string, reason string, n long")
    empty_fresh = spark.createDataFrame([], "source string, last_pickup_ts timestamp, last_ingestion_ts timestamp, "
                                            "n_trips long")
    if not is_delta(silver_path):
        print("[publish] silver.trips absente : tables qualité vides")
        return empty_daily, empty_reasons, empty_fresh
    silver = spark.read.format("delta").load(silver_path)
    valid = silver.groupBy(F.col("pickup_date").alias("day"), F.col("_source").alias("source")) \
        .agg(F.count("*").alias("n_valid"))
    fresh = silver.groupBy(F.col("_source").alias("source")).agg(
        F.max("pickup_ts").alias("last_pickup_ts"), F.max("_ingestion_ts").alias("last_ingestion_ts"),
        F.count("*").alias("n_trips"))
    if is_delta(quar_path):
        q = spark.read.format("delta").load(quar_path)
        # Jour du trajet borné à la période du projet : les dates aberrantes (2008, 2026) restent dans
        # quality_reasons mais ne créent pas de faux jours dans quality_daily.
        rej = q.withColumn("day", F.to_date("pickup_ts")) \
            .filter(F.col("day").between(F.lit("2024-10-01"), F.lit("2025-02-28"))) \
            .groupBy("day", F.col("_source").alias("source")).agg(F.count("*").alias("n_rejected"))
        reasons = q.groupBy(F.col("_source").alias("source"), F.col("_reject_reason").alias("reason")) \
            .agg(F.count("*").alias("n"))
    else:
        print(f"[publish] quarantaine absente ({quar_path}) : taux de rejet non publiés")
        rej = spark.createDataFrame([], "day date, source string, n_rejected long")
        reasons = empty_reasons
    daily = valid.join(rej, ["day", "source"], "full_outer").select(
        "day", "source", F.coalesce("n_valid", F.lit(0)).cast("long").alias("n_valid"),
        F.coalesce("n_rejected", F.lit(0)).cast("long").alias("n_rejected"))
    return daily, reasons, fresh


def quality_checks(spark: SparkSession) -> DataFrame:
    """Derniers résultats Great Expectations (fichiers JSON du contexte GX, lakehouse/quality)."""
    gx = f"{lakehouse_root()}/quality/gx"
    # Un checkpoint par chemin (silver_batch, silver_stream) : son id relie chaque validation à son chemin.
    names = {}
    for f in glob.glob(f"{gx}/checkpoints/*.json"):
        try:
            c = json.load(open(f, encoding="utf-8"))
            names[c.get("id")] = c.get("name") or os.path.splitext(os.path.basename(f))[0]
        except Exception:
            continue
    rows, latest = [], {}
    for f in glob.glob(f"{gx}/uncommitted/validations/**/*.json", recursive=True):
        try:
            doc = json.load(open(f, encoding="utf-8"))
        except Exception:
            continue
        meta = doc.get("meta", {})
        run_time = (meta.get("run_id") or {}).get("run_time") or meta.get("validation_time") or ""
        key = names.get(meta.get("checkpoint_id")) or doc.get("suite_name") or "?"
        if key not in latest or run_time > latest[key][0]:
            latest[key] = (run_time, doc)
    for suite, (run_time, doc) in latest.items():
        for r in doc.get("results", []):
            cfg = r.get("expectation_config", {})
            res = r.get("result", {})
            rows.append((str(run_time)[:19].replace("T", " "), suite, (cfg.get("meta") or {}).get("regle", cfg.get("type")),
                         cfg.get("description") or cfg.get("type"), bool(r.get("success")),
                         int(res.get("unexpected_count") or 0), int(res.get("element_count") or 0)))
    print(f"[publish] Great Expectations : {len(rows)} résultats ({len(latest)} validations)")
    schema = ("checked_at string, suite string, rule string, description string, success boolean, "
              "unexpected long, element_count long")
    df = spark.createDataFrame(rows, schema)
    return df.withColumn("checked_at", F.to_timestamp("checked_at"))


# ----------------------------------------------------------------------------- PostgreSQL
class Pg:
    def __init__(self, spark: SparkSession):
        host = os.environ.get("SERVING_PG_HOST", "ops-postgres")
        port = os.environ.get("SERVING_PG_PORT", "5432")
        db = os.environ.get("SERVING_PG_DB", "modelwatch")
        self.user = os.environ.get("POSTGRES_USER")
        self.password = os.environ.get("POSTGRES_PASSWORD")
        if not self.user or not self.password:
            raise SystemExit("POSTGRES_USER / POSTGRES_PASSWORD absents de l'environnement (.env)")
        self.url = f"jdbc:postgresql://{host}:{port}/{db}"
        self.spark = spark
        self._jvm = spark.sparkContext._jvm

    def connect(self, user: str | None = None, password: str | None = None):
        return self._jvm.java.sql.DriverManager.getConnection(
            self.url, user or self.user, password or self.password
        )

    def execute(self, sql: str | list[str]) -> None:
        conn = self.connect()
        try:
            stmt = conn.createStatement()
            for s in [sql] if isinstance(sql, str) else sql:
                stmt.execute(s)
        finally:
            conn.close()

    def write(self, df: DataFrame, table: str) -> int:
        """TRUNCATE + INSERT (table créée au premier lancement) : les vues qui en dépendent restent."""
        df = to_wall_clock(df).cache()
        (
            df.write.format("jdbc")
            .option("url", self.url)
            .option("dbtable", table)
            .option("user", self.user)
            .option("password", self.password)
            .option("driver", "org.postgresql.Driver")
            .option("truncate", "true")
            .option("batchsize", "10000")
            .mode("overwrite")
            .save()
        )
        n = df.count()
        df.unpersist()
        print(f"[publish] {table} : {n} lignes")
        return n


# ----------------------------------------------------------------------------- vues
def views_sql(min_trips: int) -> list[str]:
    k = int(min_trips)
    return [
        # Seuil d'alerte par version (D-06) et libellés des zones.
        f"""CREATE OR REPLACE VIEW serving.v_model_versions AS
            SELECT model_version, model_type, trained_at, train_period, mae_test, rmse_test,
                   f1_test, pr_auc_test, status,
                   CASE WHEN mae_test IS NOT NULL THEN mae_test * {ALERT_FACTOR} END AS mae_threshold
            FROM serving.model_versions""",
        # Heure × zone : cellules < k trajets masquées (lignes retirées), zone 0 = toutes zones.
        f"""CREATE OR REPLACE VIEW serving.v_monitoring_zone AS
            SELECT m.window_start, m.pu_zone_id,
                   CASE WHEN m.pu_zone_id = 0 THEN 'Toutes zones' ELSE z.zone END AS zone,
                   CASE WHEN m.pu_zone_id = 0 THEN 'Toutes zones' ELSE z.borough END AS borough,
                   m.model_version, v.status, m.n_trips, m.n_with_actual, m.coverage,
                   m.mae, m.rmse, m.psi, m.risk_score, m.alert, v.mae_threshold
            FROM serving.monitoring_hourly m
            LEFT JOIN serving.zones z ON z.zone_id = m.pu_zone_id
            LEFT JOIN serving.v_model_versions v ON v.model_version = m.model_version
            WHERE m.n_trips >= {k}""",
        # KPI horaires toutes zones (Grafana : MAE, PSI, risque, alerte).
        """CREATE OR REPLACE VIEW serving.v_kpi_hourly AS
            SELECT window_start, model_version, status, n_trips, n_with_actual, coverage,
                   mae, rmse, psi, risk_score, alert, mae_threshold,
                   CASE WHEN alert THEN 1 ELSE 0 END AS alert_int
            FROM serving.v_monitoring_zone WHERE pu_zone_id = 0""",
        # KPI journaliers par version (Superset : promouvoir, examiner, réentraîner, suspendre).
        f"""CREATE OR REPLACE VIEW serving.v_kpi_daily AS
            SELECT CAST(window_start AS date) AS day, model_version, MAX(status) AS status,
                   SUM(n_trips) AS n_trips,
                   SUM(mae * n_with_actual) / NULLIF(SUM(CASE WHEN mae IS NOT NULL THEN n_with_actual END), 0) AS mae,
                   SQRT(SUM(rmse * rmse * n_with_actual) / NULLIF(SUM(CASE WHEN rmse IS NOT NULL THEN n_with_actual END), 0)) AS rmse,
                   AVG(psi) AS psi_moyen, MAX(psi) AS psi_max,
                   AVG(risk_score) AS risque_moyen, MAX(risk_score) AS risque_max,
                   SUM(CASE WHEN alert THEN 1 ELSE 0 END) AS heures_en_alerte,
                   COUNT(*) AS heures, MAX(mae_threshold) AS mae_threshold
            FROM serving.v_monitoring_zone WHERE pu_zone_id = 0
            GROUP BY CAST(window_start AS date), model_version""",
        # Dernières alertes par zone (Superset : tableau « à examiner »).
        """CREATE OR REPLACE VIEW serving.v_alerts AS
            SELECT window_start, pu_zone_id, zone, borough, model_version, n_trips, mae,
                   mae_threshold, psi, risk_score
            FROM serving.v_monitoring_zone WHERE alert AND pu_zone_id <> 0""",
        f"""CREATE OR REPLACE VIEW serving.v_predictions_minute AS
            SELECT * FROM serving.predictions_minute WHERE n_trips >= {k}""",
        """CREATE OR REPLACE VIEW serving.v_scoring_activity AS
            SELECT * FROM serving.scoring_activity""",
        # MAE et biais par heure × version, toutes zones (Superset : le biais qui s'inverse).
        f"""CREATE OR REPLACE VIEW serving.v_predictions_hourly AS
            SELECT * FROM serving.predictions_hourly WHERE n_trips >= {k}""",
        # Qualité : comptes par jour et par règle (aucune donnée personnelle, pas de masquage nécessaire).
        """CREATE OR REPLACE VIEW serving.v_quality_daily AS
            SELECT day, source, n_valid, n_rejected, n_valid + n_rejected AS n_received,
                   n_rejected::double precision / NULLIF(n_valid + n_rejected, 0) AS reject_rate
            FROM serving.quality_daily""",
        """CREATE OR REPLACE VIEW serving.v_quality_reasons AS
            SELECT source, reason, n, n::double precision / NULLIF(SUM(n) OVER (PARTITION BY source), 0) AS share
            FROM serving.quality_reasons""",
        """CREATE OR REPLACE VIEW serving.v_freshness AS
            SELECT source, last_pickup_ts, last_ingestion_ts, n_trips FROM serving.freshness""",
        """CREATE OR REPLACE VIEW serving.v_quality_checks AS
            SELECT checked_at, suite, rule, description, success, unexpected, element_count
            FROM serving.quality_checks""",
    ]


# ----------------------------------------------------------------------------- rôles (T2.10)
def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def setup_roles(pg: Pg) -> dict[str, str]:
    created = {}
    for role, env in ROLES.items():
        pwd = os.environ.get(env, "")
        if not pwd:
            print(f"[publish] AVERTISSEMENT : {env} vide dans .env, rôle {role} non créé")
            continue
        pg.execute([
            f"DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') "
            f"THEN CREATE ROLE {role} LOGIN; END IF; END $$",
            f"ALTER ROLE {role} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {_quote_literal(pwd)}",
        ])
        created[role] = pwd
    db = pg.url.rsplit("/", 1)[1]
    grants = [
        f"REVOKE ALL ON DATABASE {db} FROM PUBLIC",
        "REVOKE ALL ON SCHEMA public FROM PUBLIC",
        "REVOKE ALL ON ALL TABLES IN SCHEMA serving FROM PUBLIC",
    ]
    # Les bases de métadonnées (airflow, mlflow, superset) ne sont pas ouvertes aux rôles applicatifs.
    for other in ("airflow", "mlflow", "superset"):
        grants.append(
            f"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_database WHERE datname = '{other}') "
            f"THEN EXECUTE 'REVOKE CONNECT ON DATABASE {other} FROM PUBLIC'; END IF; END $$"
        )
    if "mw_ingestion" in created:
        grants += [
            f"GRANT CONNECT ON DATABASE {db} TO mw_ingestion",
            "GRANT USAGE, CREATE ON SCHEMA serving TO mw_ingestion",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving TO mw_ingestion",
        ]
    if "mw_analyste" in created:
        grants += [
            f"GRANT CONNECT ON DATABASE {db} TO mw_analyste",
            "GRANT USAGE ON SCHEMA serving TO mw_analyste",
            "GRANT SELECT ON ALL TABLES IN SCHEMA serving TO mw_analyste",  # tables + vues
        ]
    if "mw_lecture" in created:
        grants += [
            f"GRANT CONNECT ON DATABASE {db} TO mw_lecture",
            "GRANT USAGE ON SCHEMA serving TO mw_lecture",
            "REVOKE ALL ON ALL TABLES IN SCHEMA serving FROM mw_lecture",
        ] + [f"GRANT SELECT ON serving.{v} TO mw_lecture" for v in (
            "v_model_versions", "v_monitoring_zone", "v_kpi_hourly", "v_kpi_daily",
            "v_alerts", "v_predictions_minute", "v_scoring_activity", "v_predictions_hourly",
            "v_quality_daily", "v_quality_reasons", "v_freshness", "v_quality_checks")]
    pg.execute(grants)
    print(f"[publish] rôles et droits appliqués : {', '.join(created) or 'aucun'}")
    return created


def verify_lecture(pg: Pg, password: str) -> None:
    """Fini quand (T2.10) : le rôle lecture ne voit que les vues masquées de serving."""
    conn = pg.connect("mw_lecture", password)
    try:
        stmt = conn.createStatement()
        rs = stmt.executeQuery("SELECT count(*) FROM serving.v_monitoring_zone")
        rs.next()
        n_view = rs.getLong(1)
        try:
            stmt.executeQuery("SELECT count(*) FROM serving.monitoring_hourly")
            raise SystemExit("ÉCHEC sécurité : mw_lecture lit la table brute serving.monitoring_hourly")
        except Exception as e:  # attendu : permission denied
            if "permission denied" not in str(e):
                raise
        rs = stmt.executeQuery(
            f"SELECT count(*) FROM serving.v_monitoring_zone WHERE n_trips < {MIN_TRIPS}"
        )
        rs.next()
        if rs.getLong(1) != 0:
            raise SystemExit("ÉCHEC masquage : des cellules < seuil sont visibles")
        print(f"[publish] vérifié : mw_lecture lit v_monitoring_zone ({n_view} lignes, aucune "
              f"cellule < {MIN_TRIPS} trajets) et n'a pas accès à serving.monitoring_hourly")
    finally:
        conn.close()


# ----------------------------------------------------------------------------- main
MIN_TRIPS = 10


def main(argv: list[str] | None = None) -> int:
    global MIN_TRIPS
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", choices=("auto",) + SOURCES, default="auto")
    p.add_argument("--min-trips", type=int, default=10, help="seuil de masquage RGPD (10)")
    p.add_argument("--skip-roles", action="store_true", help="ne pas créer les rôles (T2.10)")
    p.add_argument("--delta", choices=["image", "pip"], default="image",
                   help="image = conteneur Spark ; pip = venv local")
    args = p.parse_args(argv)
    MIN_TRIPS = args.min_trips

    spark = get_spark("modelwatch-publish-serving", delta=args.delta)
    require_timezone(spark)
    source = resolve_source(args.source)
    print(f"[publish] source : {source} ({lakehouse_root()})")

    monitoring = read_table(spark, "gold.monitoring_hourly", source)
    versions = read_table(spark, "gold.model_versions", source)
    predictions = read_table(spark, "gold.predictions", source)
    zones = read_zones(spark)

    pg = Pg(spark)
    pg.execute("CREATE SCHEMA IF NOT EXISTS serving")

    pg.write(zones, "serving.zones")
    pg.write(versions, "serving.model_versions")
    pg.write(monitoring, "serving.monitoring_hourly")

    if predictions is not None:
        minute = F.date_trunc("minute", F.col("pickup_ts"))
        pred_min = predictions.groupBy(minute.alias("minute_start"), "model_version").agg(
            F.count("*").alias("n_trips"),
            F.count("actual_min").alias("n_with_actual"),
            F.avg("abs_error_min").alias("mae"),
            F.avg(F.col("predicted_min") - F.col("actual_min")).alias("bias"),
            F.avg("predicted_min").alias("predicted_avg"),
            F.avg("actual_min").alias("actual_avg"),
        )
        activity = predictions.groupBy(
            F.date_trunc("minute", F.col("scored_ts")).alias("scored_minute"), "model_version"
        ).agg(F.count("*").alias("n_scored"))
        pred_hour = predictions.groupBy(F.date_trunc("hour", F.col("pickup_ts")).alias("hour_start"),
                                        "model_version").agg(
            F.count("*").alias("n_trips"),
            F.count("actual_min").alias("n_with_actual"),
            F.avg("abs_error_min").alias("mae"),
            F.avg(F.col("predicted_min") - F.col("actual_min")).alias("bias"),
        )
    else:  # tables vides au bon format : les vues et Grafana restent valides
        pred_min = spark.createDataFrame(
            [], "minute_start timestamp, model_version string, n_trips long, n_with_actual long, "
                "mae double, bias double, predicted_avg double, actual_avg double")
        activity = spark.createDataFrame([], "scored_minute timestamp, model_version string, n_scored long")
        pred_hour = spark.createDataFrame(
            [], "hour_start timestamp, model_version string, n_trips long, n_with_actual long, mae double, bias double")
    pg.write(pred_min, "serving.predictions_minute")
    pg.write(activity, "serving.scoring_activity")
    pg.write(pred_hour, "serving.predictions_hourly")

    daily, reasons, fresh = quality_tables(spark)
    pg.write(daily, "serving.quality_daily")
    pg.write(reasons, "serving.quality_reasons")
    pg.write(fresh, "serving.freshness")
    pg.write(quality_checks(spark), "serving.quality_checks")

    pg.execute(views_sql(args.min_trips))
    print(f"[publish] vues serving.v_* recréées (masquage < {args.min_trips} trajets)")

    if not args.skip_roles:
        created = setup_roles(pg)
        if "mw_lecture" in created:
            verify_lecture(pg, created["mw_lecture"])

    print("[publish] terminé")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception as exc:  # code ≠ 0 pour le DAG (§2.4)
        print(f"[publish] ERREUR : {exc}", file=sys.stderr)
        raise SystemExit(1)
