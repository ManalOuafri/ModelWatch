"""Tables de test gold.* générées à partir du contrat (bloc S, T0.8).

Produit, au format exact de spark/common/contracts.py :
  - gold.predictions        une ligne par trajet scoré et par version de modèle
  - gold.monitoring_hourly  agrégée à partir des prédictions (heure × zone × version, + zone 0)
  - gold.model_versions     4 versions (production, candidate, retired)

But : développer la publication (T1.10), Superset (T2.8) et Grafana (T2.9) sans attendre
les vraies tables de H. Les données sont fausses mais réalistes :
  - période par défaut 01/12/2024 – 28/02/2025, 20 zones fréquentées de Manhattan + aéroports ;
  - duration_gbt-v1 en production : MAE ≈ 4,6 min, puis dérive à partir du 05/01/2025
    (péage de congestion) : MAE et PSI montent en 3 jours, l'alerte se déclenche ;
  - duration_gbt-v2 candidate, scorée en parallèle à partir du 20/01/2025 : MAE ≈ 4,5 ;
  - degradation_lr-v1 (modèle 2) : remplit risk_score ;
  - quelques cases zone × heure à moins de 10 trajets (test du masquage) et des durées
    réelles inconnues (actual_min null) sur les dernières heures (test de coverage).

Écrit dans lakehouse/mock/<couche>_<table> (jamais dans lakehouse/gold/, réservé aux vraies
tables). Déterministe et idempotent : chaque lancement réécrit les mêmes tables (overwrite),
avec les mêmes valeurs (aléa = hachage de clés fixes, indépendant du partitionnement).
Chaque table est relue puis contrôlée par check_schema(..., check_nulls=True).

Lancement (depuis la racine du repo) :
  dans le conteneur Spark du socle :
    docker compose -f docker/compose.core.yml exec spark-master spark-submit scripts/mock_gold.py
  ou dans le venv local (requirements.txt, jars Delta téléchargés depuis Maven) :
    python scripts/mock_gold.py
Options : --start, --end, --drift-date, --output-root, --delta (voir --help).
Code de sortie ≠ 0 en cas d'erreur (règle du §2.4).
"""

from __future__ import annotations

import argparse
import glob
import os
import sys
from datetime import date

# Le script est lancé depuis la racine du repo : rend `spark.common` importable hors conteneur.
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from pyspark.sql import Column, DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from spark.common.contracts import ALL_ZONES, check_schema, get_contract, lakehouse_root  # noqa: E402
from spark.common.session import get_spark, require_timezone  # noqa: E402

# Zones TLC parmi les plus fréquentées (Manhattan + JFK 132, LaGuardia 138), poids relatif du volume.
ZONES = {
    237: 1.00, 161: 0.95, 236: 0.95, 162: 0.85, 230: 0.85, 186: 0.80, 142: 0.75, 170: 0.75,
    132: 0.70, 239: 0.70, 163: 0.65, 234: 0.65, 68: 0.60, 141: 0.60, 79: 0.55, 48: 0.55,
    138: 0.50, 249: 0.45, 107: 0.45, 113: 0.40,
}
AIRPORTS = (132, 138)

THRESHOLD_MAE = 5.98  # seuil provisoire de H (mae_test de v1 × 1,3), en attendant D-06
V1, V2 = "duration_gbt-v1", "duration_gbt-v2"
V2_START = "2025-01-20 00:00:00"  # v2 scorée en parallèle (shadow) à partir de cette date

MODEL_VERSIONS = [
    # model_version, type, trained_at, train_period, mae, rmse, f1, pr_auc, status
    ("duration_rf-v1", "regression", "2024-12-02 18:00:00", "2024-10-01/2024-11-30",
     4.95, 7.70, None, None, "retired"),
    (V1, "regression", "2024-12-04 09:30:00", "2024-10-01/2024-12-03",
     4.60, 7.26, None, None, "production"),
    (V2, "regression", "2025-01-19 22:00:00", "2024-10-01/2025-01-18",
     4.38, 6.95, None, None, "candidate"),
    ("degradation_lr-v1", "classification", "2025-02-03 10:00:00", "2024-12-04/2025-02-02",
     None, None, 0.670, 0.726, "production"),
]


# ---------------------------------------------------------------------------
# Aléa déterministe : fonction de clés fixes, pas de rand() (dépend du partitionnement).
# ---------------------------------------------------------------------------


def uniform(*keys: Column | str, salt: str) -> Column:
    """Nombre dans ]0, 1[ tiré d'un hachage des clés : même entrée -> même valeur."""
    h = F.xxhash64(F.lit(salt), *keys)
    return (F.pmod(h, F.lit(1_000_000_007)) + F.lit(0.5)) / F.lit(1_000_000_007.0)


def normal(*keys: Column | str, salt: str) -> Column:
    """Loi normale centrée réduite (Box-Muller) à partir de deux uniformes."""
    u1 = uniform(*keys, salt=salt + ":u1")
    u2 = uniform(*keys, salt=salt + ":u2")
    return F.sqrt(F.lit(-2.0) * F.log(u1)) * F.cos(F.lit(2.0 * 3.141592653589793) * u2)


def drift_level(ts: Column, drift_date: str) -> Column:
    """0 avant la date de dérive, monte linéairement jusqu'à 1 en 3 jours."""
    hours = (F.unix_timestamp(ts) - F.unix_timestamp(F.lit(f"{drift_date} 00:00:00").cast("timestamp"))) / 3600.0
    return F.greatest(F.lit(0.0), F.least(F.lit(1.0), hours / F.lit(72.0)))


# ---------------------------------------------------------------------------
# Génération
# ---------------------------------------------------------------------------


def hourly_grid(spark: SparkSession, start: str, end: str) -> DataFrame:
    """Une ligne par heure × zone, avec le nombre de trajets de l'heure."""
    hours = spark.range(1).select(
        F.explode(
            F.expr(f"sequence(timestamp'{start} 00:00:00', timestamp'{end} 23:00:00', interval 1 hour)")
        ).alias("window_start")
    )
    zones = spark.createDataFrame([(z, w) for z, w in ZONES.items()], "pu_zone_id int, weight double")
    hour = F.hour("window_start")
    # Profil journalier : creux la nuit, pics 8–9 h et 17–19 h.
    profile = (
        F.when(hour.between(1, 5), 0.08)
        .when(hour.isin(0, 6, 23), 0.30)
        .when(hour.isin(8, 9, 17, 18, 19), 1.00)
        .otherwise(0.70)
    )
    weekend = F.when(F.dayofweek("window_start").isin(1, 7), 0.75).otherwise(1.0)
    expected = F.lit(45.0) * F.col("weight") * profile * weekend
    noise = F.lit(1.0) + F.lit(0.25) * normal("window_start", "pu_zone_id", salt="volume")
    n = F.greatest(F.lit(0), F.round(expected * noise)).cast("int")
    return hours.crossJoin(zones).withColumn("n", n).where("n > 0")


def make_predictions(spark: SparkSession, start: str, end: str, drift_date: str) -> DataFrame:
    zone_ids = list(ZONES)
    trips = (
        hourly_grid(spark, start, end)
        .withColumn("k", F.explode(F.sequence(F.lit(1), F.col("n"))))
        .withColumn("key", F.concat_ws("|", F.date_format("window_start", "yyyyMMddHH"), "pu_zone_id", "k"))
    )
    u = lambda name: uniform("key", salt=name)  # noqa: E731
    z = lambda name: normal("key", salt=name)  # noqa: E731

    do_idx = F.floor(u("do") * len(zone_ids)).cast("int")
    trips = trips.select(
        F.sha2(F.concat_ws("|", F.lit("mock"), "key"), 256).alias("trip_id"),
        F.timestamp_seconds(F.unix_timestamp("window_start") + F.floor(u("sec") * 3600)).alias("pickup_ts"),
        "pu_zone_id",
        F.element_at(F.array(*[F.lit(x) for x in zone_ids]), do_idx + 1).alias("do_zone_id"),
        "key",
    )

    # Durée réelle : ~13 min en ville, ~40 min depuis/vers un aéroport ; après la dérive,
    # trajets plus courts (péage) et plus variables.
    airport = F.col("pu_zone_id").isin(*AIRPORTS) | F.col("do_zone_id").isin(*AIRPORTS)
    base = F.when(airport, 40.0).otherwise(13.0)
    d = drift_level(F.col("pickup_ts"), drift_date)
    actual = base * (F.lit(1.0) - F.lit(0.18) * d) * F.exp(F.lit(0.35) * z("dur"))
    trips = trips.withColumn("actual", F.least(F.lit(180.0), F.greatest(F.lit(1.0), actual))).withColumn("d", d)

    # Erreur des modèles : v1 calée sur 2024 (MAE ≈ 4,6), se dégrade après la dérive
    # (biais +3 min, plus de dispersion -> MAE ≈ 7). v2 réentraînée : MAE ≈ 4,5.
    err_v1 = F.lit(3.0) * F.col("d") + (F.lit(5.7) + F.lit(2.5) * F.col("d")) * z("err_v1")
    err_v2 = F.lit(0.3) + F.lit(5.5) * z("err_v2")

    def scored(version: str, err: Column, df: DataFrame) -> DataFrame:
        return df.select(
            "trip_id",
            F.lit(version).alias("model_version"),
            "pickup_ts", "pu_zone_id", "do_zone_id",
            F.least(F.lit(180.0), F.greatest(F.lit(1.0), F.col("actual") + err)).alias("predicted_min"),
            "actual", "key",
        )

    preds = scored(V1, err_v1, trips).unionByName(
        scored(V2, err_v2, trips.where(F.col("pickup_ts") >= F.lit(V2_START).cast("timestamp")))
    )

    # Durée réelle inconnue : trajets des 3 dernières heures, plus 1 % au hasard.
    last_hours = F.lit(f"{end} 21:00:00").cast("timestamp")
    unknown = (F.col("pickup_ts") >= last_hours) | (uniform("key", salt="missing") < 0.01)
    actual_min = F.when(unknown, F.lit(None).cast("double")).otherwise(F.round("actual", 2))
    return preds.select(
        "trip_id", "model_version", "pickup_ts", "pu_zone_id", "do_zone_id",
        F.round("predicted_min", 2).alias("predicted_min"),
        actual_min.alias("actual_min"),
        F.round(F.abs(F.round("predicted_min", 2) - actual_min), 2).alias("abs_error_min"),
        F.timestamp_seconds(
            F.unix_timestamp("pickup_ts") + F.lit(2) + F.floor(uniform("key", "model_version", salt="lag") * 20)
        ).alias("scored_ts"),
    )


def make_monitoring(preds: DataFrame, drift_date: str) -> DataFrame:
    """Agrège les prédictions comme compute_monitoring.py (H) ; PSI et risk_score simulés."""
    p = preds.withColumn("window_start", F.date_trunc("hour", "pickup_ts"))
    aggs = [
        F.count("*").alias("n_trips"),
        F.count("actual_min").alias("n_with_actual"),
        F.avg("abs_error_min").alias("mae"),
        F.sqrt(F.avg(F.col("abs_error_min") * F.col("abs_error_min"))).alias("rmse"),
    ]
    by_zone = p.groupBy("window_start", "pu_zone_id", "model_version").agg(*aggs)
    all_zones = p.groupBy("window_start", "model_version").agg(*aggs).withColumn("pu_zone_id", F.lit(ALL_ZONES))
    m = by_zone.unionByName(all_zones)

    # PSI (dérive des données, indépendant de la version) : ~0,05 en régime normal, ~0,35 après
    # la dérive, plus bruité sur les petites cases ; null sous 30 durées connues (comme H).
    d = drift_level(F.col("window_start"), drift_date)
    psi_noise = F.abs(normal("window_start", "pu_zone_id", salt="psi"))
    psi = (F.lit(0.03) + F.lit(0.22) * d) * (F.lit(1.0) + F.lit(0.5) * psi_noise) + F.lit(1.5) / (
        F.col("n_with_actual") + F.lit(10.0)
    )
    psi = F.when(F.col("n_with_actual") < 30, None).otherwise(psi)

    # risk_score (modèle 2) : monte avec la MAE de l'heure ; à comparer au seuil de décision 0,7.
    risk = F.lit(1.0) / (
        F.lit(1.0) + F.exp(-(F.coalesce(F.col("mae"), F.lit(THRESHOLD_MAE)) - F.lit(THRESHOLD_MAE)) * 1.2
                          - F.lit(0.4) * normal("window_start", "pu_zone_id", "model_version", salt="risk"))
    )

    return m.select(
        "window_start",
        F.col("pu_zone_id").cast("int"),
        "model_version",
        F.col("n_trips").cast("long"),
        F.col("n_with_actual").cast("long"),
        F.round(F.col("n_with_actual") / F.col("n_trips"), 4).alias("coverage"),
        F.round("mae", 3).alias("mae"),
        F.round("rmse", 3).alias("rmse"),
        F.round(psi, 4).alias("psi"),
        F.round(risk, 4).alias("risk_score"),
        F.coalesce(F.col("mae") > F.lit(THRESHOLD_MAE), F.lit(False)).alias("alert"),
    )


def make_model_versions(spark: SparkSession) -> DataFrame:
    # trained_at passe par une chaîne puis un cast : interprétée au fuseau de la session
    # (America/New_York), pas au fuseau de la machine comme un datetime Python.
    ddl = ("model_version string, model_type string, trained_at string, train_period string, "
           "mae_test double, rmse_test double, f1_test double, pr_auc_test double, status string")
    return spark.createDataFrame(MODEL_VERSIONS, ddl).withColumn("trained_at", F.col("trained_at").cast("timestamp"))


# ---------------------------------------------------------------------------
# Écriture
# ---------------------------------------------------------------------------


def mock_path(table_name: str, root: str) -> str:
    c = get_contract(table_name)
    return f"{root}/mock/{c.layer}_{c.table}"


def conform(df: DataFrame, table_name: str) -> DataFrame:
    """Colonnes dans l'ordre et aux types exacts du contrat."""
    schema = get_contract(table_name).schema
    return df.select([F.col(f.name).cast(f.dataType).alias(f.name) for f in schema.fields])


def write_table(spark: SparkSession, df: DataFrame, table_name: str, root: str) -> int:
    path = mock_path(table_name, root)
    df = check_schema(conform(df, table_name), table_name)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    back = check_schema(spark.read.format("delta").load(path), table_name, check_nulls=True)
    n = back.count()
    print(f"[mock_gold] {table_name:<24} {n:>9} lignes -> {path} (check_schema OK)", flush=True)
    return n


def delta_mode() -> str:
    """image si les jars Delta sont déjà dans Spark (conteneur du socle), sinon pip (venv)."""
    spark_home = os.environ.get("SPARK_HOME", "/opt/spark")
    return "image" if glob.glob(os.path.join(spark_home, "jars", "delta-spark_*.jar")) else "pip"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Génère les tables de test gold.* (T0.8).")
    p.add_argument("--start", default="2024-12-01", help="premier jour (défaut 2024-12-01)")
    p.add_argument("--end", default="2025-02-28", help="dernier jour inclus (défaut 2025-02-28)")
    p.add_argument("--drift-date", default="2025-01-05", help="début de la dérive (péage, défaut 2025-01-05)")
    p.add_argument("--output-root", default=None,
                   help="racine du lakehouse (défaut LAKEHOUSE_ROOT ou lakehouse) ; tables dans <racine>/mock/")
    p.add_argument("--delta", choices=("auto", "image", "pip"), default="auto",
                   help="source des jars Delta (auto : image dans le conteneur, pip sinon)")
    a = p.parse_args(argv)
    for name in ("start", "end", "drift_date"):
        date.fromisoformat(getattr(a, name))  # lève ValueError si la date est invalide
    if a.start > a.end:
        p.error("--start doit précéder --end")
    return a


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    root = (a.output_root or lakehouse_root()).rstrip("/\\")
    spark = get_spark("mock_gold", delta=delta_mode() if a.delta == "auto" else a.delta)
    require_timezone(spark)
    spark.sparkContext.setLogLevel("WARN")
    print(f"[mock_gold] période {a.start} -> {a.end}, dérive le {a.drift_date}, racine {root}", flush=True)

    preds = make_predictions(spark, a.start, a.end, a.drift_date).persist()
    write_table(spark, preds, "gold.predictions", root)
    write_table(spark, make_monitoring(preds, a.drift_date), "gold.monitoring_hourly", root)
    write_table(spark, make_model_versions(spark), "gold.model_versions", root)
    preds.unpersist()

    # Résumé de contrôle : la dérive doit se voir sur la zone 0 de v1.
    mon = spark.read.format("delta").load(mock_path("gold.monitoring_hourly", root))
    (
        mon.where(f"pu_zone_id = {ALL_ZONES}")
        .withColumn("periode", F.when(F.col("window_start") < F.lit(f"{a.drift_date} 00:00:00").cast("timestamp"),
                                      "avant dérive").otherwise("après dérive"))
        .groupBy("model_version", "periode")
        .agg(F.count("*").alias("heures"), F.round(F.avg("mae"), 2).alias("mae_moy"),
             F.round(F.avg("psi"), 3).alias("psi_moy"), F.sum(F.col("alert").cast("int")).alias("heures_en_alerte"))
        .orderBy("model_version", F.desc("periode"))
        .show(truncate=False)
    )
    small = mon.where(f"pu_zone_id <> {ALL_ZONES} AND n_trips < 10").count()
    print(f"[mock_gold] cases zone × heure à moins de 10 trajets (à masquer) : {small}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # code ≠ 0 et message clair pour le DAG (§2.4)
        print(f"[mock_gold] ERREUR : {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
