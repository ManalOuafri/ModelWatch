"""Session Spark partagée par les tests de spark/common (une seule JVM pour tous les tests)."""

import os
import sys

import pyspark
import pytest

from spark.common.session import get_spark


@pytest.fixture(scope="session")
def spark():
    # Utilise le Spark embarqué par le paquet pyspark installé, même si un
    # SPARK_HOME d'une autre version existe sur la machine, et le même
    # interpréteur Python pour les workers que pour le driver.
    os.environ["SPARK_HOME"] = os.path.dirname(pyspark.__file__)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    # Petite session locale, sans interface web (le port 4040 peut être pris par le conteneur Spark).
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--master local[2] --conf spark.ui.enabled=false pyspark-shell"
    session = get_spark("tests_spark_common", delta="off")  # ces tests n'écrivent pas de table Delta
    session.conf.set("spark.sql.shuffle.partitions", "1")
    yield session
    session.stop()
