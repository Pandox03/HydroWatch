"""ML 2/2 - Prevision de la demande en eau a H+1 par zone (regression, Spark MLlib + MLflow).

Cible : consommation facturee de l'heure suivante, normalisee par le debit moyen de la zone (ratio),
ce qui permet un modele unique pour toutes les zones. Les metriques sont restituees en m3/h.
Features : retards (1h, 2h, 3h, 24h, 168h), moyenne glissante 24 h, heure cyclique, jour, temperature.
Reference de comparaison : modele naif de persistance (demande(h+1) = demande(h)).
"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler  # noqa: E402
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from hydrowatch import config  # noqa: E402
from hydrowatch.lake import build_spark, read_delta, write_delta  # noqa: E402
from hydrowatch.tracking import tracked_run  # noqa: E402

EXPERIMENT = "hydrowatch-demand-forecast"
BASE_FEATURES = [
    "demand_ratio", "demand_ratio_lag1h", "demand_ratio_lag2h", "demand_ratio_lag3h", "demand_ratio_lag24h",
    "demand_ratio_lag168h", "demand_roll_mean_24h", "temp_c", "hod_sin", "hod_cos", "dow", "is_weekend", "month",
    "n_connections", "base_flow_m3h",
]


def regression_metrics(pred, pred_col: str = "prediction") -> dict:
    """MAE/RMSE en m3/h (ratio x debit moyen), R2 et MAPE sur le ratio."""
    p = pred.withColumn("err_m3h", (F.col(pred_col) - F.col("label")) * F.col("base_flow_m3h"))
    agg = p.agg(
        F.avg(F.abs("err_m3h")).alias("mae_m3h"),
        F.sqrt(F.avg(F.col("err_m3h") ** 2)).alias("rmse_m3h"),
        (F.avg(F.when(F.col("label") > 0.05, F.abs(F.col(pred_col) - F.col("label")) / F.col("label"))) * 100).alias("mape_pct"),
    ).first()
    r2 = RegressionEvaluator(labelCol="label", predictionCol=pred_col, metricName="r2").evaluate(p)
    return {"mae_m3h": agg.mae_m3h, "rmse_m3h": agg.rmse_m3h, "mape_pct": agg.mape_pct, "r2": r2}


def make_pipeline(kind: str, feats: list[str]) -> tuple[Pipeline, dict]:
    imputed = [f"{c}_imp" for c in feats]
    stages = [
        Imputer(inputCols=feats, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed, outputCol="features_raw", handleInvalid="keep"),
    ]
    if kind == "linear_regression":
        stages += [
            StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True),
            LinearRegression(featuresCol="features", labelCol="label", regParam=0.001, elasticNetParam=0.0, maxIter=200),
        ]
        hp = {"regParam": 0.001}
    elif kind == "random_forest":
        stages += [RandomForestRegressor(featuresCol="features_raw", labelCol="label", numTrees=100, maxDepth=10, seed=42)]
        hp = {"numTrees": 100, "maxDepth": 10}
    elif kind == "gbt":
        stages += [GBTRegressor(featuresCol="features_raw", labelCol="label", maxIter=120, maxDepth=6, stepSize=0.1, seed=42)]
        hp = {"maxIter": 120, "maxDepth": 6, "stepSize": 0.1}
    else:
        raise ValueError(kind)
    return Pipeline(stages=stages), hp


def main() -> None:
    config.ensure_dirs()
    spark = build_spark("hydro-06-train-demand")
    raw = read_delta(spark, config.GOLD / "features_demand")

    has_week = raw.where("demand_ratio_lag168h IS NOT NULL AND target_ratio_next_h IS NOT NULL").count() > 500
    feats = BASE_FEATURES if has_week else [f for f in BASE_FEATURES if f != "demand_ratio_lag168h"]
    if not has_week:
        print("Historique < ~10 jours : retard 168h ignore.")

    df = (
        raw.withColumn("hod_sin", F.sin(2 * math.pi * F.col("hod_next") / 24))
        .withColumn("hod_cos", F.cos(2 * math.pi * F.col("hod_next") / 24))
        .select("zone_id", "hour_ts", "target_ratio_next_h", *[F.col(c).cast("double").alias(c) for c in feats])
        .withColumn("t", F.col("hour_ts").cast("long"))
        .withColumn("label", F.col("target_ratio_next_h"))
    )
    required = ["demand_ratio_lag1h", "demand_ratio_lag24h"] + (["demand_ratio_lag168h"] if has_week else [])
    usable = df.na.drop(subset=required)
    labeled = usable.where("label IS NOT NULL").cache()
    n = labeled.count()
    if n < 500:
        sys.exit(f"Pas assez de donnees pour la prevision ({n}).")
    q60, q80 = labeled.approxQuantile("t", [0.60, 0.80], 0.001)
    train, val, test = (
        labeled.where(F.col("t") < q60),
        labeled.where((F.col("t") >= q60) & (F.col("t") < q80)),
        labeled.where(F.col("t") >= q80),
    )
    print(f"Lignes={n:,} train={train.count():,} val={val.count():,} test={test.count():,}")

    baseline = regression_metrics(test.withColumn("pred_naive", F.col("demand_ratio")), "pred_naive")
    print(f"  baseline persistance (test) : MAE={baseline['mae_m3h']:.2f} m3/h  RMSE={baseline['rmse_m3h']:.2f}  MAPE={baseline['mape_pct']:.1f}%")

    results: dict[str, dict] = {}
    with tracked_run(EXPERIMENT, "demand-forecast-selection") as parent:
        parent.params({"n_rows": n, "split": "temporal 60/20/20", "target": "billed demand H+1 (ratio of zone mean flow)"})
        parent.metrics({f"baseline_test_{k}": v for k, v in baseline.items()})
        for kind in ("linear_regression", "random_forest", "gbt"):
            pipe, hp = make_pipeline(kind, feats)
            with tracked_run(EXPERIMENT, f"candidate-{kind}", nested=True) as run:
                m = pipe.fit(train)
                met = regression_metrics(m.transform(val))
                results[kind] = met
                run.params({"model": kind, **hp})
                run.metrics({f"val_{k}": v for k, v in met.items()})
                print(f"  {kind:<18} val MAE={met['mae_m3h']:.2f} m3/h  RMSE={met['rmse_m3h']:.2f}  MAPE={met['mape_pct']:.1f}%  R2={met['r2']:.3f}")

        best = min(results, key=lambda k: results[k]["rmse_m3h"])
        pipe, hp = make_pipeline(best, feats)
        final = pipe.fit(labeled.where(F.col("t") < q80))
        met_test = regression_metrics(final.transform(test))
        gain = 1 - met_test["mae_m3h"] / baseline["mae_m3h"]
        print(f"Meilleur modele : {best}\nTEST  MAE={met_test['mae_m3h']:.2f} m3/h  RMSE={met_test['rmse_m3h']:.2f}  "
              f"MAPE={met_test['mape_pct']:.1f}%  R2={met_test['r2']:.3f}  (MAE reduit de {gain:.0%} vs persistance)")
        parent.params({"best_model": best, **hp})
        parent.metrics({f"test_{k}": v for k, v in met_test.items()})
        parent.tags({"stage": "candidate", "task": "demand_forecast"})
        parent.spark_model(final, "model")
        final.write().overwrite().save(str(config.MODELS / "demand_forecaster"))

        # Predictions : historique (test inclus) + PREVISIONS H+1 (derniere heure, cible inconnue)
        scored = final.transform(usable)
        split = F.when(F.col("label").isNull(), "forecast").when(F.col("t") < q60, "train").when(F.col("t") < q80, "val").otherwise("test")
        out = scored.select(
            "zone_id",
            F.col("hour_ts"),
            (F.col("hour_ts") + F.expr("INTERVAL 1 HOUR")).alias("forecast_for_ts"),
            (F.col("label") * F.col("base_flow_m3h")).alias("y_true_m3h"),
            (F.col("prediction") * F.col("base_flow_m3h")).alias("y_pred_m3h"),
            split.alias("split"),
            F.lit(best).alias("model"),
        )
        write_delta(out, config.GOLD / "demand_forecast")

        report = {
            "task": "demand_forecast_h+1",
            "best_model": best,
            "features": feats,
            "validation": results,
            "baseline_persistence_test": baseline,
            "test": met_test,
            "mae_improvement_vs_persistence": gain,
        }
        path = config.REPORTS / "demand_metrics.json"
        path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        parent.artifact(str(path))
    spark.stop()


if __name__ == "__main__":
    main()
