"""ML 1/2 - Detection de fuites (classification binaire, Spark MLlib + MLflow).

Cible : `label_leak` = une fuite declaree est active sur la zone pendant l'heure.
Methode :
  * split TEMPOREL (train 60 % / validation 15 % / test 25 %) -> pas de fuite d'information du futur ;
  * classes desequilibrees (~8 % de fuites) -> poids de classes + metriques PR-AUC, precision, rappel, F1 ;
  * 3 modeles compares sur la validation (Regression logistique, Random Forest, GBT) ;
  * le meilleur est re-entraine sur train+validation puis evalue UNE fois sur le test.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from hydrowatch import config  # noqa: E402
from hydrowatch.lake import build_spark, read_delta, write_delta  # noqa: E402
from hydrowatch.tracking import tracked_run  # noqa: E402

FEATURES = [
    "flow_in_med_m3h", "flow_in_min_m3h", "billed_m3h", "nrw_ratio", "flow_ratio_base",
    "pressure_avg_bar", "pressure_min_bar", "pressure_std_bar",
    "flow_vs_baseline", "pressure_vs_baseline", "nrw_vs_baseline", "d_pressure_1h", "d_flow_1h",
    "pressure_vs_baseline_roll6h", "pressure_vs_baseline_roll12h", "pressure_vs_baseline_roll24h",
    "nrw_vs_baseline_roll6h", "nrw_vs_baseline_roll12h", "nrw_vs_baseline_roll24h",
    "temp_c", "hod", "dow", "is_weekend", "is_night",
    "n_connections", "pipe_length_km", "avg_pipe_age_years", "nominal_pressure_bar", "base_flow_m3h",
]
EXPERIMENT = "hydrowatch-leak-detection"


def classification_metrics(pred) -> dict:
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
    c = pred.agg(
        F.sum(F.when((F.col("prediction") == 1) & (F.col("label") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("prediction") == 1) & (F.col("label") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("prediction") == 0) & (F.col("label") == 1), 1).otherwise(0)).alias("fn"),
        F.sum(F.when((F.col("prediction") == 0) & (F.col("label") == 0), 1).otherwise(0)).alias("tn"),
    ).first()
    tp, fp, fn, tn = (int(c[k] or 0) for k in ("tp", "fp", "fn", "tn"))
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {
        "auc_pr": ev.setMetricName("areaUnderPR").evaluate(pred),
        "auc_roc": ev.setMetricName("areaUnderROC").evaluate(pred),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": (tp + tn) / max(tp + fp + fn + tn, 1),
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
    }


def make_pipeline(kind: str) -> tuple[Pipeline, dict]:
    imputed = [f"{c}_imp" for c in FEATURES]
    stages = [
        Imputer(inputCols=FEATURES, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed, outputCol="features_raw", handleInvalid="keep"),
    ]
    common = dict(labelCol="label", weightCol="w")
    if kind == "logistic_regression":
        stages += [
            StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True),
            LogisticRegression(featuresCol="features", maxIter=200, regParam=0.01, elasticNetParam=0.0, **common),
        ]
        hp = {"maxIter": 200, "regParam": 0.01}
    elif kind == "random_forest":
        stages += [
            VectorAssembler(inputCols=["features_raw"], outputCol="features"),
            RandomForestClassifier(featuresCol="features", numTrees=150, maxDepth=8, seed=42, **common),
        ]
        hp = {"numTrees": 150, "maxDepth": 8}
    elif kind == "gbt":
        stages += [
            VectorAssembler(inputCols=["features_raw"], outputCol="features"),
            GBTClassifier(featuresCol="features", maxIter=80, maxDepth=5, stepSize=0.1, seed=42, **common),
        ]
        hp = {"maxIter": 80, "maxDepth": 5, "stepSize": 0.1}
    else:
        raise ValueError(kind)
    return Pipeline(stages=stages), hp


def importances(model) -> dict:
    clf = model.stages[-1]
    if hasattr(clf, "featureImportances"):
        vals = clf.featureImportances.toArray()
    else:
        vals = [abs(x) for x in clf.coefficients.toArray()]
    pairs = sorted(zip(FEATURES, (float(v) for v in vals)), key=lambda x: -x[1])
    return dict(pairs)


def main() -> None:
    config.ensure_dirs()
    spark = build_spark("hydro-05-train-leak")
    raw = read_delta(spark, config.GOLD / "features_leak")
    df = raw.select(
        "zone_id", "hour_ts", "label_leak", "label_mature", *[F.col(c).cast("double").alias(c) for c in FEATURES]
    ).withColumn("t", F.col("hour_ts").cast("long"))

    labeled = df.where("label_mature AND label_leak IS NOT NULL").withColumn("label", F.col("label_leak").cast("double")).cache()
    n = labeled.count()
    if n < 500:
        sys.exit(f"Pas assez de donnees etiquetees ({n}) pour entrainer.")
    q60, q75 = labeled.approxQuantile("t", [0.60, 0.75], 0.001)
    train = labeled.where(F.col("t") < q60)
    val = labeled.where((F.col("t") >= q60) & (F.col("t") < q75))
    test = labeled.where(F.col("t") >= q75)

    def weighted(d, p_pos):
        return d.withColumn("w", F.when(F.col("label") == 1, (1 - p_pos) / p_pos).otherwise(1.0))

    pos_rate = train.agg(F.avg("label")).first()[0] or 0.05
    pos_rate_tv = labeled.where(F.col("t") < q75).agg(F.avg("label")).first()[0] or pos_rate
    train_w, val_w = weighted(train, pos_rate).cache(), weighted(val, pos_rate)
    print(f"Etiquetees={n:,}  train={train.count():,}  val={val.count():,}  test={test.count():,}  taux de fuite (train)={pos_rate:.1%}")

    candidates = ["logistic_regression", "random_forest", "gbt"]
    val_results: dict[str, dict] = {}
    with tracked_run(EXPERIMENT, "leak-detection-selection") as parent:
        parent.params({"n_labeled": n, "pos_rate_train": round(pos_rate, 4), "split": "temporal 60/15/25", "n_features": len(FEATURES)})
        for kind in candidates:
            pipe, hp = make_pipeline(kind)
            with tracked_run(EXPERIMENT, f"candidate-{kind}", nested=True) as run:
                m = pipe.fit(train_w)
                met_val = classification_metrics(m.transform(val_w))
                met_train = classification_metrics(m.transform(train_w))
                val_results[kind] = met_val
                run.params({"model": kind, **hp})
                run.metrics({**{f"val_{k}": v for k, v in met_val.items()}, "train_auc_pr": met_train["auc_pr"]})
                print(f"  {kind:<20} val AUC-PR={met_val['auc_pr']:.3f}  F1={met_val['f1']:.3f}  P={met_val['precision']:.3f}  R={met_val['recall']:.3f}  (train AUC-PR={met_train['auc_pr']:.3f})")

        best = max(val_results, key=lambda k: val_results[k]["auc_pr"])
        print(f"Meilleur modele (validation, AUC-PR) : {best}")

        # Re-entrainement sur train+validation, evaluation finale unique sur le test
        tv_w = weighted(labeled.where(F.col("t") < q75), pos_rate_tv).cache()
        pipe, hp = make_pipeline(best)
        final = pipe.fit(tv_w)
        test_w = weighted(test, pos_rate_tv)
        met_test = classification_metrics(final.transform(test_w))
        imp = importances(final)
        print(f"TEST  AUC-PR={met_test['auc_pr']:.3f}  AUC-ROC={met_test['auc_roc']:.3f}  F1={met_test['f1']:.3f}  "
              f"P={met_test['precision']:.3f}  R={met_test['recall']:.3f}  (tp={met_test['tp']} fp={met_test['fp']} fn={met_test['fn']})")
        print("Top variables :", ", ".join(f"{k}={v:.3f}" for k, v in list(imp.items())[:6]))

        parent.params({"best_model": best, **hp})
        parent.metrics({f"test_{k}": v for k, v in met_test.items()})
        parent.tags({"stage": "candidate", "task": "leak_detection"})
        parent.spark_model(final, "model")

        model_dir = config.MODELS / "leak_detector"
        final.write().overwrite().save(str(model_dir))

        # Scores sur toutes les heures (y compris non etiquetees = surveillance courante)
        scored = final.transform(df.withColumn("label", F.col("label_leak").cast("double")).withColumn("w", F.lit(1.0)))
        split = (
            F.when(~F.col("label_mature"), "unlabeled_recent")
            .when(F.col("t") < q60, "train")
            .when(F.col("t") < q75, "val")
            .otherwise("test")
        )
        out = scored.select(
            "zone_id", "hour_ts", "label_leak", "label_mature",
            vector_to_array("probability")[1].alias("prob_leak"),
            F.col("prediction").cast("int").alias("pred_leak"),
            split.alias("split"),
            F.lit(best).alias("model"),
        )
        write_delta(out, config.GOLD / "leak_scores")

        report = {
            "task": "leak_detection",
            "best_model": best,
            "split": {"train": "60%", "val": "15%", "test": "25% (temporel)"},
            "n_labeled": n,
            "positive_rate_train": pos_rate,
            "validation": val_results,
            "test": met_test,
            "feature_importance": imp,
        }
        path = config.REPORTS / "leak_metrics.json"
        path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        parent.artifact(str(path))
    spark.stop()


if __name__ == "__main__":
    main()
