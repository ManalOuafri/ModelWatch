"""Entraînement du modèle 2 : risque que la MAE dépasse le seuil l'heure suivante (T2.6, §2.4).

Entrée : gold.monitoring_hourly (fenêtres 1 h × zone), features de ml/monitoring/risk_features.py.
Modèle : régression logistique MLlib, pondération des classes (positifs rares, D-03), petite
grille de régularisation choisie sur la PR-AUC de validation, seuil de décision choisi sur la
validation (meilleur F1). Comparaison sur le test avec la règle de seuil (« alerte maintenant
=> alerte l'heure suivante ») : rappel, précision, F1, PR-AUC.

Sources (`--source`) de gold.monitoring_hourly :
  - auto    : table réelle si elle existe, sinon l'échantillon ;
  - silver / sample : lakehouse/gold/monitoring_hourly / lakehouse/sample/gold_monitoring_hourly ;
  - raw_all : historique de développement lakehouse/dev/gold_monitoring_hourly, construit
              depuis les Parquet déc. 2024 – fév. 2025 (score_batch.py + compute_monitoring.py
              --source raw_all) : il couvre la dérive du 05/01/2025 (D-03).

Suivi MLflow (expérience degradation_classifier) ; si le modèle bat la règle sur la PR-AUC de
test, enregistrement dans le registre `degradation_lr` -> version `degradation_lr-v<n>` (§2.1).
compute_monitoring.py l'utilise ensuite pour remplir risk_score.

Lancement (conteneur Spark) :
    spark-submit ml/training/train_classifier.py [--source raw_all]
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.data import delta_exists, log as _log, output_path, split_days
from ml.model_versions import sync_model_versions
from ml.monitoring.risk_features import FEATURE_COLUMNS, LABEL, MIN_TRIPS_LABEL, RULE_PREDICTION, RULE_SCORE, build_features
from ml.registry import CLASSIFIER_MODEL, dfs_tmpdir, resolve_model, run_metric, setup_mlflow
from spark.common.contracts import check_schema
from spark.common.session import get_spark

EXPERIMENT = "degradation_classifier"
TABLE = "gold.monitoring_hourly"
PROVISIONAL_THRESHOLD_FACTOR = 1.3  # même seuil provisoire que compute_monitoring (D-06)
REG_PARAMS = [0.0, 0.01, 0.1]
PROBA = "risk"


def log(msg: str) -> None:
    _log("train_classifier", msg)


def binary_metrics(df: DataFrame, pred_col: str, score_col: str) -> dict[str, float]:
    """Rappel, précision, F1 (prédiction 0/1) et PR-AUC (score continu)."""
    r = df.agg(
        F.sum(((F.col(pred_col) == 1) & (F.col(LABEL) == 1)).cast("long")).alias("tp"),
        F.sum(((F.col(pred_col) == 1) & (F.col(LABEL) == 0)).cast("long")).alias("fp"),
        F.sum(((F.col(pred_col) == 0) & (F.col(LABEL) == 1)).cast("long")).alias("fn"),
    ).first()
    tp, fp, fn = (r.tp or 0), (r.fp or 0), (r.fn or 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    pr_auc = BinaryClassificationEvaluator(rawPredictionCol=score_col, labelCol=LABEL,
                                           metricName="areaUnderPR").evaluate(df)
    return {"precision": precision, "recall": recall, "f1": f1, "pr_auc": pr_auc,
            "tp": float(tp), "fp": float(fp), "fn": float(fn)}


def fmt(m: dict[str, float]) -> str:
    return (f"rappel {m['recall']:.3f} · précision {m['precision']:.3f} · F1 {m['f1']:.3f} · "
            f"PR-AUC {m['pr_auc']:.3f} (VP {int(m['tp'])}, FP {int(m['fp'])}, FN {int(m['fn'])})")


def best_threshold(scored: DataFrame) -> tuple[float, float]:
    """Seuil de probabilité qui maximise le F1 sur `scored` (un seul passage sur les données)."""
    grid = [round(0.05 * i, 2) for i in range(1, 20)]
    aggs = []
    for i, t in enumerate(grid):
        pred = F.col(PROBA) >= t
        aggs += [F.sum((pred & (F.col(LABEL) == 1)).cast("long")).alias(f"tp{i}"),
                 F.sum((pred & (F.col(LABEL) == 0)).cast("long")).alias(f"fp{i}")]
    r = scored.agg(F.sum(F.col(LABEL).cast("long")).alias("pos"), *aggs).first()
    best = (0.5, -1.0)
    for i, t in enumerate(grid):
        tp, fp = r[f"tp{i}"] or 0, r[f"fp{i}"] or 0
        p = tp / (tp + fp) if tp + fp else 0.0
        rc = tp / r.pos if r.pos else 0.0
        f1 = 2 * p * rc / (p + rc) if p + rc else 0.0
        if f1 > best[1]:
            best = (t, f1)
    return best


def main() -> int:
    p = argparse.ArgumentParser(description="Entraînement du modèle 2 (risque de dégradation)")
    p.add_argument("--source", choices=["auto", "silver", "sample", "raw_all"], default="auto")
    p.add_argument("--regression-version", help="version du modèle 1 dont on lit les fenêtres ; défaut : la dernière")
    p.add_argument("--threshold", type=float, help="seuil de MAE (D-06) ; défaut provisoire : mae_test du modèle 1 × 1,3")
    p.add_argument("--train-end", help="dernier jour du train (AAAA-MM-JJ) ; défaut : 70 %% des jours")
    p.add_argument("--val-end", help="dernier jour de la validation ; défaut : 85 %% des jours")
    p.add_argument("--no-register", action="store_true")
    args = p.parse_args()
    t0 = time.time()

    spark = get_spark("train_classifier")
    spark.sparkContext.setLogLevel("WARN")
    mlflow = setup_mlflow(EXPERIMENT)

    source = args.source
    if source == "auto":
        source = "silver" if delta_exists(output_path(TABLE, "silver")) else "sample"
    path = output_path(TABLE, source)
    if not delta_exists(path):
        raise FileNotFoundError(f"{TABLE} absente : {path} (lancer compute_monitoring.py)")
    reg = resolve_model(mlflow, args.regression_version)
    threshold = args.threshold
    if threshold is None:
        threshold = run_metric(mlflow, reg.run_id, "mae_test") * PROVISIONAL_THRESHOLD_FACTOR
    hourly = check_schema(spark.read.format("delta").load(path), TABLE).filter(F.col("model_version") == reg.model_version)
    log(f"source={source} ({path}) · fenêtres du modèle {reg.model_version} · seuil MAE > {threshold:.3f} min")

    data = build_features(hourly, threshold).withColumn("day", F.to_date("window_start")).cache()
    labelled = data.filter(F.col(LABEL).isNotNull())
    days = [r.day for r in labelled.select("day").distinct().collect()]
    start, t_end, v_end, end = split_days(days, args.train_end, args.val_end)
    log(f"découpage : train {start} → {t_end} · validation → {v_end} · test → {end}")

    train = labelled.filter(F.col("day") <= F.lit(t_end))
    val = labelled.filter((F.col("day") > F.lit(t_end)) & (F.col("day") <= F.lit(v_end))).cache()
    test = labelled.filter(F.col("day") > F.lit(v_end)).cache()
    counts = {name: d.agg(F.count("*").alias("n"), F.sum(LABEL).alias("pos")).first()
              for name, d in (("train", train), ("validation", val), ("test", test))}
    for name, c in counts.items():
        log(f"{name} : {c.n} fenêtres · {int(c.pos or 0)} positives ({100 * (c.pos or 0) / max(c.n, 1):.1f} %)")
    n, pos = counts["train"].n, counts["train"].pos or 0
    if pos == 0 or counts["test"].pos in (None, 0):
        raise RuntimeError("aucune fenêtre positive dans le train ou le test : prolonger l'historique ou baisser le seuil (D-03)")
    # Pondération équilibrée (D-03) : chaque classe pèse autant au total.
    w_pos, w_neg = n / (2 * pos), n / (2 * (n - pos))
    train = train.withColumn("w", F.when(F.col(LABEL) == 1, w_pos).otherwise(w_neg)).cache()

    with mlflow.start_run(run_name=f"lr-{source}") as run:
        mlflow.set_tags({"task": "T2.6", "model_type": "classification", "source": source,
                         "regression_version": reg.model_version})
        mlflow.log_params({"source": source, "threshold_mae": threshold, "min_trips_label": MIN_TRIPS_LABEL,
                           "train_start": str(start), "train_end": str(t_end), "val_end": str(v_end),
                           "test_end": str(end), "class_weight_pos": w_pos, "class_weight_neg": w_neg,
                           "features": ",".join(FEATURE_COLUMNS)})
        mlflow.log_metrics({f"n_{k}": float(c.n) for k, c in counts.items()}
                           | {f"positives_{k}": float(c.pos or 0) for k, c in counts.items()})

        assembler = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features")
        to_proba = lambda d: d.withColumn(PROBA, vector_to_array("probability")[1])  # noqa: E731
        best = None
        for reg_param in REG_PARAMS:
            lr = LogisticRegression(featuresCol="features", labelCol=LABEL, weightCol="w",
                                    regParam=reg_param, elasticNetParam=0.0, maxIter=100)
            model = Pipeline(stages=[assembler, lr]).fit(train)
            pr = BinaryClassificationEvaluator(rawPredictionCol=PROBA, labelCol=LABEL,
                                               metricName="areaUnderPR").evaluate(to_proba(model.transform(val)))
            log(f"régularisation {reg_param} · PR-AUC validation {pr:.3f}")
            mlflow.log_metric(f"pr_auc_val_reg{reg_param}", pr)
            if best is None or pr > best[2]:
                best = (reg_param, model, pr)
        reg_param, model, pr_val = best

        val_scored = to_proba(model.transform(val))
        decision, f1_val = best_threshold(val_scored)
        log(f"retenu : régularisation {reg_param} · seuil de décision {decision} (F1 validation {f1_val:.3f})")

        test_scored = to_proba(model.transform(test)).withColumn("pred", (F.col(PROBA) >= decision).cast("double"))
        m_model = binary_metrics(test_scored, "pred", PROBA)
        m_rule = binary_metrics(test_scored, RULE_PREDICTION, RULE_SCORE)
        log(f"règle de seuil · test {fmt(m_rule)}")
        log(f"modèle 2       · test {fmt(m_model)}")
        mlflow.log_params({"best_reg_param": reg_param, "decision_threshold": decision})
        mlflow.log_metrics({f"{k}_test": v for k, v in m_model.items()}
                           | {f"rule_{k}_test": v for k, v in m_rule.items()}
                           | {"pr_auc_val": pr_val, "f1_val": f1_val})

        coefs = model.stages[-1].coefficients.toArray().tolist()
        ranked = sorted(zip(FEATURE_COLUMNS, coefs), key=lambda x: -abs(x[1]))
        log("coefficients (features standardisées en interne) : " + ", ".join(f"{n} {v:+.3f}" for n, v in ranked[:8]))
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "classifier.json"), "w", encoding="utf-8") as f:
                json.dump({"decision_threshold": decision, "threshold_mae": threshold,
                           "min_trips_label": MIN_TRIPS_LABEL, "features": FEATURE_COLUMNS,
                           "coefficients": dict(ranked)}, f, indent=2)
            mlflow.log_artifact(os.path.join(tmp, "classifier.json"))

        beats = m_model["pr_auc"] > m_rule["pr_auc"]
        mlflow.set_tag("beats_rule", str(beats).lower())
        if not beats:
            log("ATTENTION : le modèle 2 ne bat pas la règle de seuil (PR-AUC test) ; non enregistré")
        elif args.no_register:
            log("--no-register : modèle non enregistré")
        else:
            info = mlflow.spark.log_model(model, artifact_path="model", registered_model_name=CLASSIFIER_MODEL,
                                          dfs_tmpdir=dfs_tmpdir())
            version = f"{CLASSIFIER_MODEL}-v{info.registered_model_version}"
            mlflow.set_tag("model_version", version)
            log(f"modèle enregistré : {version} (run {run.info.run_id})")
    sync_model_versions(spark, mlflow, source)

    log(f"terminé en {time.time() - t0:.0f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
