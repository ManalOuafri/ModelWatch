"""Cube analytique Spark SQL de la qualité des modèles (T2.7, §2.4 « Cube »).

Fait de base : une ligne par heure × zone de départ × version du modèle 1, construite à partir de
gold.predictions (sommes additives : erreurs absolues, carrées, signées) et de
gold.monitoring_hourly (PSI, alerte, risque du modèle 2), enrichie par dim.zones.

Dimensions et hiérarchies :
  - modèle : nom du modèle -> version ;
  - zone   : arrondissement (borough) -> zone TLC ;
  - période: mois -> semaine -> jour ; heure de la journée (0–23) ; type de jour (semaine / week-end).
Mesures : n_trips, n_with_actual, mae, rmse, bias (prédit − réel, signe = sur/sous-estimation),
avg_predicted_min, avg_actual_min, psi (moyenne pondérée par les durées connues), alert_hours,
alert_rate, risk_mean. Toutes sont recalculées à partir de sommes, donc justes à tout niveau.

Le cube est calculé par GROUPING SETS (Spark SQL) ; la colonne `level` nomme l'agrégat
(ex. `version×semaine`, `version×zone×semaine`). Écrit en Delta (réécrit à chaque lancement :
idempotent), hors contrat : table interne au bloc H, lue par les requêtes d'exemple et le rapport.
  - source silver  -> lakehouse/gold/cube_quality
  - source sample  -> lakehouse/sample/gold_cube_quality
  - source raw_all -> lakehouse/dev/gold_cube_quality (historique déc. 2024 – fév. 2025)
Les cellules de moins de 10 trajets ne doivent pas être publiées telles quelles (§0 RGPD) : le
masquage est fait à la publication (`serving`, bloc S) ; les requêtes d'exemple filtrent n_trips ≥ 10.

Lancement (conteneur Spark) :
    spark-submit spark/gold/build_cube.py [--source raw_all] [--export ml/cube_examples.md]
"""

from __future__ import annotations

import argparse
import os
import sys
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml.data import delta_exists, log as _log, output_path, resolve_source
from spark.common.contracts import check_schema, table_path
from spark.common.session import get_spark

ZONES_CSV = "data/raw/taxi_zone_lookup.csv"
MIN_CELL_TRIPS = 10  # seuil de masquage RGPD (§0), appliqué dans les requêtes d'exemple

#: Agrégats calculés (GROUPING SETS) : nom du niveau -> colonnes de regroupement.
LEVELS: dict[str, list[str]] = {
    "version": ["model_name", "model_version"],
    "version×mois": ["model_name", "model_version", "month"],
    "version×semaine": ["model_name", "model_version", "week"],
    "version×jour": ["model_name", "model_version", "day"],
    "version×heure": ["model_name", "model_version", "hour_of_day"],
    "version×type_jour×heure": ["model_name", "model_version", "day_type", "hour_of_day"],
    "version×arrondissement": ["model_name", "model_version", "borough"],
    "version×arrondissement×semaine": ["model_name", "model_version", "borough", "week"],
    "version×zone": ["model_name", "model_version", "borough", "pu_zone_id", "zone"],
    "version×zone×semaine": ["model_name", "model_version", "borough", "pu_zone_id", "zone", "week"],
}
DIMENSIONS = ["model_name", "model_version", "borough", "pu_zone_id", "zone", "month", "week", "day",
              "day_type", "hour_of_day"]


def log(msg: str) -> None:
    _log("build_cube", msg)


def cube_path(source: str) -> str:
    """Même emplacement que les tables Gold de la source, table `cube_quality` (hors contrat)."""
    base = output_path("gold.predictions", source)  # .../gold/predictions, .../sample/gold_predictions, ...
    return base[: -len("predictions")] + "cube_quality"


def load_zones(spark: SparkSession) -> DataFrame:
    """dim.zones (bloc M) si la table existe, sinon le référentiel TLC brut au même format."""
    path = table_path("dim.zones")
    if delta_exists(path):
        return check_schema(spark.read.format("delta").load(path), "dim.zones")
    csv = spark.read.option("header", True).csv(ZONES_CSV)
    zones = csv.select(
        F.col("LocationID").cast("int").alias("zone_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        F.col("service_zone").alias("service_zone"),
    )
    return check_schema(zones, "dim.zones")


def build_fact(spark: SparkSession, source: str) -> DataFrame:
    """Fait heure × zone × version (sommes additives + mesures de monitoring + dimensions)."""
    p_path, m_path = output_path("gold.predictions", source), output_path("gold.monitoring_hourly", source)
    for t, path in (("gold.predictions", p_path), ("gold.monitoring_hourly", m_path)):
        if not delta_exists(path):
            raise FileNotFoundError(f"{t} absente : {path} (lancer score_batch.py puis compute_monitoring.py)")
    preds = check_schema(spark.read.format("delta").load(p_path), "gold.predictions")
    mon = check_schema(spark.read.format("delta").load(m_path), "gold.monitoring_hourly")

    err = F.col("predicted_min") - F.col("actual_min")
    keys = ["window_start", "pu_zone_id", "model_version"]
    hourly = preds.withColumn("window_start", F.date_trunc("hour", "pickup_ts")).groupBy(*keys).agg(
        F.count("*").alias("n_trips"),
        F.count("actual_min").alias("n_with_actual"),
        F.sum(F.abs(err)).alias("sum_abs_err"),
        F.sum(err * err).alias("sum_sq_err"),
        F.sum(err).alias("sum_err"),
        F.sum("predicted_min").alias("sum_predicted"),
        F.sum("actual_min").alias("sum_actual"),
    )
    monitoring = mon.filter(F.col("pu_zone_id") > 0).select(*keys, "psi", "alert", "risk_score")
    zones = F.broadcast(load_zones(spark).withColumnRenamed("zone_id", "pu_zone_id").drop("service_zone"))
    return (
        hourly.join(monitoring, keys, "left")
        .join(zones, "pu_zone_id", "left")
        .withColumn("model_name", F.regexp_extract("model_version", r"^(.*)-v\d+$", 1))
        .withColumn("month", F.date_format("window_start", "yyyy-MM"))
        .withColumn("week", F.date_format(F.date_trunc("week", "window_start"), "yyyy-MM-dd"))
        .withColumn("day", F.to_date("window_start"))
        .withColumn("hour_of_day", F.hour("window_start"))
        .withColumn("day_type", F.when(F.dayofweek("window_start").isin(1, 7), "week-end").otherwise("semaine"))
        .withColumn("borough", F.coalesce("borough", F.lit("Unknown")))
    )


def build_cube(spark: SparkSession, fact: DataFrame) -> DataFrame:
    """GROUPING SETS en Spark SQL sur la vue `cube_fact`."""
    fact.createOrReplaceTempView("cube_fact")
    sets = ", ".join("(" + ", ".join(cols) + ")" for cols in LEVELS.values())
    # Nom du niveau à partir des colonnes regroupées (grouping() vaut 0 si la colonne est regroupée).
    level_case = "CASE " + " ".join(
        "WHEN " + " AND ".join(f"grouping({d}) = {0 if d in cols else 1}" for d in DIMENSIONS)
        + f" THEN '{name}'" for name, cols in LEVELS.items()
    ) + " END"
    return spark.sql(f"""
        SELECT {level_case} AS level,
               {", ".join(DIMENSIONS)},
               SUM(n_trips)                                    AS n_trips,
               SUM(n_with_actual)                              AS n_with_actual,
               SUM(sum_abs_err) / SUM(n_with_actual)           AS mae,
               SQRT(SUM(sum_sq_err) / SUM(n_with_actual))      AS rmse,
               SUM(sum_err) / SUM(n_with_actual)               AS bias,
               SUM(sum_predicted) / SUM(n_trips)               AS avg_predicted_min,
               SUM(sum_actual) / SUM(n_with_actual)            AS avg_actual_min,
               SUM(psi * n_with_actual) / SUM(CASE WHEN psi IS NOT NULL THEN n_with_actual END) AS psi,
               SUM(CAST(alert AS INT))                         AS alert_hours,
               AVG(CAST(alert AS DOUBLE))                      AS alert_rate,
               AVG(risk_score)                                 AS risk_mean
        FROM cube_fact
        GROUP BY GROUPING SETS ({sets})
    """)


EXAMPLES: list[tuple[str, str, str]] = [
    (
        "Q1 · Évolution hebdomadaire : erreur, biais et dérive (décision : examiner un changement de trafic)",
        "Le biais change de signe et le PSI monte quand le trafic change, même si la MAE reste stable.",
        f"""SELECT week, model_version, n_trips, ROUND(mae, 2) AS mae, ROUND(rmse, 2) AS rmse,
                  ROUND(bias, 2) AS bias, ROUND(avg_actual_min, 2) AS duree_moy, ROUND(psi, 3) AS psi,
                  alert_hours, ROUND(risk_mean, 3) AS risk_mean
           FROM cube_quality WHERE level = 'version×semaine' AND n_trips >= {MIN_CELL_TRIPS}
           ORDER BY model_version, week""",
    ),
    (
        "Q2 · Biais par arrondissement, avant / après le 05/01/2025 (où le modèle s'est-il trompé de sens ?)",
        "Semaines entières avant la semaine du 06/01/2025 contre semaines à partir du 06/01/2025, par version "
        "(une version entraînée après le 05/01 n'a pas de « avant »). Les versions ne couvrent pas forcément "
        "la même période : comparer v1 et v2 semaine par semaine avec Q1.",
        f"""SELECT model_version, borough,
                  ROUND(SUM(CASE WHEN week <  '2025-01-06' THEN bias * n_with_actual END)
                      / SUM(CASE WHEN week <  '2025-01-06' THEN n_with_actual END), 2) AS biais_avant,
                  ROUND(SUM(CASE WHEN week >= '2025-01-06' THEN bias * n_with_actual END)
                      / SUM(CASE WHEN week >= '2025-01-06' THEN n_with_actual END), 2) AS biais_apres,
                  ROUND(SUM(CASE WHEN week <  '2025-01-06' THEN mae * n_with_actual END)
                      / SUM(CASE WHEN week <  '2025-01-06' THEN n_with_actual END), 2) AS mae_avant,
                  ROUND(SUM(CASE WHEN week >= '2025-01-06' THEN mae * n_with_actual END)
                      / SUM(CASE WHEN week >= '2025-01-06' THEN n_with_actual END), 2) AS mae_apres,
                  SUM(n_trips) AS n_trips
           FROM cube_quality WHERE level = 'version×arrondissement×semaine'
           GROUP BY model_version, borough HAVING SUM(n_trips) >= {MIN_CELL_TRIPS}
           ORDER BY model_version, n_trips DESC""",
    ),
    (
        "Q3 · Erreur par heure de la journée, semaine et week-end (quand le modèle est-il le moins fiable ?)",
        "Chaque version sur toute sa période notée : pour comparer deux versions à période égale, voir Q1.",
        f"""SELECT model_version, hour_of_day,
                  ROUND(MAX(CASE WHEN day_type = 'semaine'  THEN mae END), 2) AS mae_semaine,
                  ROUND(MAX(CASE WHEN day_type = 'week-end' THEN mae END), 2) AS mae_weekend,
                  ROUND(MAX(CASE WHEN day_type = 'semaine'  THEN bias END), 2) AS biais_semaine,
                  ROUND(MAX(CASE WHEN day_type = 'week-end' THEN bias END), 2) AS biais_weekend,
                  SUM(n_trips) AS n_trips
           FROM cube_quality WHERE level = 'version×type_jour×heure' AND n_trips >= {MIN_CELL_TRIPS}
           GROUP BY model_version, hour_of_day ORDER BY model_version, hour_of_day""",
    ),
    (
        "Q4 · Zones à fort volume (≥ 10 000 trajets) où le modèle est le moins fiable (où réentraîner en priorité ?)",
        "Le taux d'alerte n'est pas utilisé pour classer : avec les minimums de volume de D-06, il dépend "
        "surtout du trafic de la zone (les petites zones n'alertent presque jamais).",
        """SELECT model_version, borough, zone, pu_zone_id, n_trips, ROUND(mae, 2) AS mae, ROUND(rmse, 2) AS rmse,
                  ROUND(bias, 2) AS bias, ROUND(psi, 3) AS psi, ROUND(alert_rate * 100, 1) AS pct_heures_en_alerte
           FROM cube_quality WHERE level = 'version×zone' AND n_trips >= 10000
           ORDER BY mae DESC LIMIT 10""",
    ),
]


def markdown_table(pdf) -> str:
    """Tableau Markdown sans dépendance (pandas.to_markdown demande `tabulate`, absent de l'image)."""
    cell = lambda v: "" if v is None or v != v else str(v)  # noqa: E731  (v != v : NaN)
    lines = ["| " + " | ".join(map(str, pdf.columns)) + " |", "|" + "---|" * len(pdf.columns)]
    lines += ["| " + " | ".join(cell(v) for v in row) + " |" for row in pdf.itertuples(index=False)]
    return "\n".join(lines)


def run_examples(spark: SparkSession, export: str | None, source: str, path: str) -> None:
    md = ["# Cube Spark SQL — requêtes d'exemple (T2.7)\n",
          f"Généré par `spark/gold/build_cube.py --source {source}` à partir de `{path}`.",
          f"Cellules de moins de {MIN_CELL_TRIPS} trajets exclues (§0 RGPD). "
          "`bias` = prédit − réel (positif : le modèle surestime la durée).\n"]
    if source == "silver":
        md.insert(-1, "Trajets 2025 = le flux rejoué, soit 15 % des trajets (D-02) : comparer les MAE et les "
                      "biais d'une période à l'autre, pas les volumes.")
    for title, note, sql in EXAMPLES:
        log(title)
        pdf = spark.sql(sql).toPandas()
        print(pdf.to_string(index=False), flush=True)
        md += [f"## {title}\n"] + ([f"{note}\n"] if note else []) + [
            "```sql", " ".join(sql.split()), "```\n", markdown_table(pdf), ""]
    if export:
        os.makedirs(os.path.dirname(export) or ".", exist_ok=True)
        with open(export, "w", encoding="utf-8") as f:
            f.write("\n".join(md) + "\n")
        log(f"résultats écrits dans {export}")


def main() -> int:
    p = argparse.ArgumentParser(description="Cube Spark SQL de la qualité des modèles")
    p.add_argument("--source", choices=["auto", "silver", "sample", "raw_all"], default="auto")
    p.add_argument("--export", help="fichier Markdown où écrire les résultats des requêtes d'exemple")
    args = p.parse_args()
    t0 = time.time()

    spark = get_spark("build_cube")
    spark.sparkContext.setLogLevel("WARN")
    source = args.source
    if source == "auto":
        source = "silver" if delta_exists(output_path("gold.predictions", "silver")) else resolve_source("sample")

    cube = build_cube(spark, build_fact(spark, source))
    out = cube_path(source)
    cube.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(out)
    cube = spark.read.format("delta").load(out)
    cube.createOrReplaceTempView("cube_quality")
    unnamed = cube.filter(F.col("level").isNull()).count()
    if unnamed:
        raise RuntimeError(f"{unnamed} lignes du cube sans niveau : LEVELS et DIMENSIONS ne correspondent pas")
    counts = {r.level: r["count"] for r in cube.groupBy("level").count().collect()}
    log(f"source={source} · cube écrit dans {out} : {sum(counts.values())} lignes · "
        + ", ".join(f"{k} {v}" for k, v in sorted(counts.items())))

    run_examples(spark, args.export, source, out)
    log(f"terminé en {time.time() - t0:.0f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
