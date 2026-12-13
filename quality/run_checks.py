"""Contrôles Great Expectations seuls (point d'entrée du §2.4, T1.5).

    docker compose -f docker/compose.core.yml exec spark-master \
        spark-submit quality/run_checks.py --layer bronze|silver [--source batch|stream] [--sample]

--layer bronze : données qui entrent dans Silver (bronze.trips) ; informatif : affiche le
                 nombre de lignes en défaut par règle (GE) et le taux de rejet de la quarantaine.
--layer silver : silver.trips (ou l'échantillon avec --sample) ; bloquant : code de sortie 1
                 si une seule ligne ne respecte pas la suite (checkpoint GE d'Airflow).

Met à jour les Data Docs dans lakehouse/quality/ (chemin affiché à la fin).
Code de sortie ≠ 0 en cas d'erreur.
"""

import argparse
import sys

from pyspark.sql import functions as F

from quality.great_expectations.suite import data_docs_index, prepare, run_suite
from spark.common.bronze import bronze_path
from spark.common.cleaning import BATCH_PERIOD, STREAM_PERIOD, split_valid
from spark.common.contracts import check_schema, sample_path, table_path
from spark.common.quarantine import reject_rates
from spark.common.session import get_spark

PERIODS = {"batch": BATCH_PERIOD, "stream": STREAM_PERIOD}


def log(msg: str) -> None:
    print(f"[run_checks] {msg}", flush=True)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--layer", choices=["bronze", "silver"], required=True)
    p.add_argument("--source", choices=list(PERIODS), default="batch",
                   help="chemin vérifié : la période des dates en dépend (défaut : batch)")
    p.add_argument("--sample", action="store_true", help="silver : vérifier l'échantillon de T1.2")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    period = PERIODS[args.source]
    spark = get_spark(f"run_checks_{args.layer}")

    if args.layer == "bronze":
        path = bronze_path()
        raw = spark.read.format("delta").load(path)
    else:
        path = sample_path("silver.trips") if args.sample else table_path("silver.trips")
        raw = check_schema(spark.read.format("delta").load(path), "silver.trips")
    log(f"couche={args.layer} source={args.source} période={period} table={path}")

    df = prepare(raw.filter(F.col("_source") == args.source), args.layer).cache()
    total = df.count()
    if total == 0:
        raise RuntimeError(f"aucune ligne `_source = {args.source}` dans {path}")

    success, results = run_suite(df, args.layer, period, name=f"{args.layer}_{args.source}")
    log(f"{total} lignes vérifiées · Great Expectations : {'OK' if success else 'des règles échouent'}")
    for r in results:
        # Taux sur toutes les lignes, pour comparer les règles entre elles ; une règle
        # conditionnelle (trajet_immobile) ne porte que sur une partie des lignes.
        scope = f" [sur {r.checked} lignes concernées]" if r.checked != total else ""
        log(f"  {'ok ' if r.success else 'KO '} {r.rule:<26} {r.unexpected:>9} "
            f"({100.0 * r.unexpected / total:6.3f} %)  {r.description}{scope}")

    if args.layer == "bronze":
        # Taux de la quarantaine : une ligne compte une fois, pour sa première règle non respectée.
        _, rejected = split_valid(df, period)
        rates = reject_rates(rejected, total)
        n_rejected = sum(n for _, n, _ in rates)
        log(f"quarantaine : {n_rejected} lignes rejetées sur {total} ({100.0 * n_rejected / total:.2f} %)")
        for rule, n, pct in rates:
            log(f"  {rule:<26} {n:>9} ({pct:6.3f} %)")

    log(f"Data Docs : {data_docs_index()}")
    spark.stop()
    if args.layer == "silver" and not success:
        log("ÉCHEC : silver.trips ne respecte pas la suite (contrôle bloquant)")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
