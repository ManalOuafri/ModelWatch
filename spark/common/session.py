"""Création de la SparkSession commune à tous les jobs (T1.1).

Dans les conteneurs Spark, la configuration vient déjà de docker/spark/spark-defaults.conf
(cluster, Delta, fuseau) et les jars Delta sont dans l'image : `get_spark` la confirme.
"""

from typing import Literal

from pyspark.sql import SparkSession

from spark.common.contracts import TIMEZONE

DeltaMode = Literal["image", "pip", "off"]


def get_spark(app_name: str, delta: DeltaMode = "image") -> SparkSession:
    """SparkSession au fuseau du contrat (§2.1), avec Delta Lake selon `delta` :

    - "image" : jars Delta déjà présents (conteneurs Spark du projet) — cas des jobs ;
    - "pip"   : jars téléchargés depuis Maven par delta-spark (venv local) ;
    - "off"   : sans Delta (tests unitaires qui n'écrivent pas de table).
    """
    builder = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", TIMEZONE)
    if delta != "off":
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    if delta == "pip":
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(builder)
    return builder.getOrCreate()


def require_timezone(spark: SparkSession) -> None:
    """Lève une erreur si la session n'est pas au fuseau du contrat.

    Le trip_id et pickup_date dépendent de l'heure locale : un mauvais fuseau
    donnerait d'autres identifiants et d'autres partitions, sans autre erreur visible.
    """
    tz = spark.conf.get("spark.sql.session.timeZone")
    if tz != TIMEZONE:
        raise RuntimeError(
            f"spark.sql.session.timeZone vaut {tz!r}, le contrat impose {TIMEZONE!r} "
            "(utiliser spark.common.session.get_spark)"
        )
