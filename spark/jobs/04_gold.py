"""GOLD : tables agregees orientees metier, consommees par le SQL, le ML et les dashboards.

  zone_hourly      vue fusionnee batch + speed (1 ligne / zone / heure), avec la part de chaque source
  cube_nrw         cube analytique Spark SQL (CUBE district x zone x jour) : volumes, NRW, pression, fuites
  features_leak    feature engineering pour la detection de fuites (+ etiquette issue des interventions)
  features_demand  feature engineering pour la prevision de demande H+1 (retards, saisonnalite, meteo)
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from hydrowatch import config  # noqa: E402
from hydrowatch.lake import build_spark, read_delta, write_delta  # noqa: E402

G = config.GOLD
MIN_READINGS_PER_HOUR = 30  # une heure avec moins de 30 mesures de debit (sur 60) est jugee incomplete


def shifted(df, hours: int, cols: list[str], suffix: str):
    """Valeurs de `cols` decalees de `hours` heures (jointure temporelle exacte, robuste aux trous)."""
    return df.select(
        "zone_id",
        (F.col("hour_ts") + F.expr(f"INTERVAL {hours} HOURS")).alias("hour_ts"),
        *[F.col(c).alias(f"{c}_{suffix}") for c in cols],
    )


def sensor(kind: str, col: str = "value"):
    return F.when(F.col("sensor_type") == kind, F.col(col))


def build_zone_hourly(spark, readings, zones):
    h = readings.where(F.col("zone_id") != "NET").withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
    hourly = h.groupBy("zone_id", "hour_ts").agg(
        F.avg(sensor("FLOW_IN")).alias("flow_in_avg_m3h"),
        F.expr("percentile_approx(CASE WHEN sensor_type = 'FLOW_IN' THEN value END, 0.5)").alias("flow_in_med_m3h"),
        F.min(sensor("FLOW_IN")).alias("flow_in_min_m3h"),
        F.avg(sensor("BILLED_FLOW")).alias("billed_m3h"),
        F.avg(sensor("PRESSURE")).alias("pressure_avg_bar"),
        F.min(sensor("PRESSURE")).alias("pressure_min_bar"),
        F.max(sensor("PRESSURE")).alias("pressure_max_bar"),
        F.stddev(sensor("PRESSURE")).alias("pressure_std_bar"),
        F.avg(sensor("LEVEL")).alias("level_avg_pct"),
        F.count(F.when(F.col("sensor_type") == "FLOW_IN", 1)).alias("n_flow_in"),
        F.count(F.when(F.col("sensor_type") == "BILLED_FLOW", 1)).alias("n_billed"),
        F.count("*").alias("n_readings"),
        F.sum(F.when(F.col("_source") == "batch_scada", 1).otherwise(0)).alias("n_from_batch"),
        F.sum(F.when(F.col("_source") != "batch_scada", 1).otherwise(0)).alias("n_from_stream"),
    )
    temp = (
        readings.where(F.col("sensor_type") == "TEMPERATURE")
        .withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
        .groupBy("hour_ts")
        .agg(F.avg("value").alias("temp_c"))
    )
    return (
        hourly.join(temp, "hour_ts", "left")
        .join(zones.select("zone_id", "zone_name", "district"), "zone_id")
        .withColumn("hour_complete", (F.col("n_flow_in") >= MIN_READINGS_PER_HOUR) & (F.col("n_billed") >= MIN_READINGS_PER_HOUR))
        .withColumn("day", F.to_date("hour_ts"))
    )


def build_labels(spark, hours_df, leaks):
    """Etiquette = une fuite declaree chevauche l'heure (verite terrain issue des interventions / CDC)."""
    lk = leaks.select(
        F.col("zone_id").alias("lk_zone"),
        "leak_id",
        "started_at",
        F.coalesce("repaired_at", F.lit("2999-01-01").cast("timestamp")).alias("ended_at"),
        "flow_loss_m3h",
    )
    hours = hours_df.select("zone_id", "hour_ts")
    cond = (
        (hours["zone_id"] == lk["lk_zone"])
        & (lk["started_at"] < hours["hour_ts"] + F.expr("INTERVAL 1 HOUR"))
        & (lk["ended_at"] > hours["hour_ts"])
    )
    return (
        hours.join(F.broadcast(lk), cond, "left")
        .groupBy("zone_id", "hour_ts")
        .agg(
            F.max(F.when(F.col("leak_id").isNotNull(), 1).otherwise(0)).alias("label_leak"),
            F.max("flow_loss_m3h").alias("leak_flow_loss_m3h"),
        )
    )


def build_cube(spark, zone_hourly, labels):
    zh = zone_hourly.where("hour_complete").join(labels.select("zone_id", "hour_ts", "label_leak"), ["zone_id", "hour_ts"], "left")
    zh.createOrReplaceTempView("zone_hourly_v")
    return spark.sql(
        """
        SELECT
          district, zone_id, day,
          grouping_id(district, zone_id, day)                         AS grouping_level,
          COUNT(*)                                                    AS n_hours,
          ROUND(SUM(flow_in_avg_m3h), 2)                              AS volume_in_m3,
          ROUND(SUM(billed_m3h), 2)                                   AS volume_billed_m3,
          ROUND(SUM(flow_in_avg_m3h) - SUM(billed_m3h), 2)            AS volume_lost_m3,
          ROUND((SUM(flow_in_avg_m3h) - SUM(billed_m3h)) / SUM(flow_in_avg_m3h) * 100, 2) AS nrw_pct,
          ROUND(AVG(pressure_avg_bar), 3)                             AS pressure_avg_bar,
          ROUND(MIN(pressure_min_bar), 3)                             AS pressure_min_bar,
          SUM(COALESCE(label_leak, 0))                                AS leak_hours
        FROM zone_hourly_v
        GROUP BY CUBE (district, zone_id, day)
        """
    )


def build_leak_features(spark, zone_hourly, zones, labels):
    base = zone_hourly.where("hour_complete").join(zones.drop("zone_name", "district"), "zone_id")
    base = (
        base.withColumn("hod", F.hour("hour_ts"))
        .withColumn("dow", F.dayofweek("hour_ts"))
        .withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
        .withColumn("is_night", F.col("hod").between(1, 5).cast("int"))
        .withColumn("nrw_ratio", (F.col("flow_in_med_m3h") - F.col("billed_m3h")) / F.col("flow_in_med_m3h"))
        .withColumn("flow_ratio_base", F.col("flow_in_med_m3h") / F.col("base_flow_m3h"))
    )
    # Profil "normal" par zone x heure x type de jour (mediane robuste aux fuites, sans etiquette)
    prof = base.groupBy("zone_id", "hod", "is_weekend").agg(
        F.expr("percentile_approx(flow_in_med_m3h, 0.5)").alias("base_flow_med"),
        F.expr("percentile_approx(pressure_avg_bar, 0.5)").alias("base_pressure_med"),
        F.expr("percentile_approx(nrw_ratio, 0.5)").alias("base_nrw_med"),
    )
    f = (
        base.join(prof, ["zone_id", "hod", "is_weekend"])
        .withColumn("flow_vs_baseline", F.col("flow_in_med_m3h") / F.col("base_flow_med") - 1)
        .withColumn("pressure_vs_baseline", F.col("pressure_avg_bar") - F.col("base_pressure_med"))
        .withColumn("nrw_vs_baseline", F.col("nrw_ratio") - F.col("base_nrw_med"))
    )
    prev = shifted(f, 1, ["pressure_avg_bar", "flow_in_med_m3h"], "lag1h")
    f = (
        f.join(prev, ["zone_id", "hour_ts"], "left")
        .withColumn("d_pressure_1h", F.col("pressure_avg_bar") - F.col("pressure_avg_bar_lag1h"))
        .withColumn("d_flow_1h", F.col("flow_in_med_m3h") / F.col("flow_in_med_m3h_lag1h") - 1)
        .drop("pressure_avg_bar_lag1h", "flow_in_med_m3h_lag1h")
    )
    secs = F.col("hour_ts").cast("long")
    for hrs in (6, 12, 24):
        w = Window.partitionBy("zone_id").orderBy(secs).rangeBetween(-(hrs - 1) * 3600, 0)
        f = f.withColumn(f"pressure_vs_baseline_roll{hrs}h", F.avg("pressure_vs_baseline").over(w)).withColumn(
            f"nrw_vs_baseline_roll{hrs}h", F.avg("nrw_vs_baseline").over(w)
        )
    f = f.join(labels, ["zone_id", "hour_ts"], "left")

    # Maturite des etiquettes : les fuites des derniers jours ne sont pas encore toutes declarees
    max_ts = f.agg(F.max("hour_ts")).first()[0]
    f = f.withColumn(
        "label_mature", F.col("hour_ts") <= F.lit(max_ts) - F.expr(f"INTERVAL {config.LABEL_MATURITY_HOURS} HOURS")
    )
    keep = [
        "zone_id", "hour_ts", "label_leak", "leak_flow_loss_m3h", "label_mature",
        "flow_in_med_m3h", "flow_in_min_m3h", "billed_m3h", "nrw_ratio", "flow_ratio_base",
        "pressure_avg_bar", "pressure_min_bar", "pressure_std_bar",
        "flow_vs_baseline", "pressure_vs_baseline", "nrw_vs_baseline", "d_pressure_1h", "d_flow_1h",
        "pressure_vs_baseline_roll6h", "pressure_vs_baseline_roll12h", "pressure_vs_baseline_roll24h",
        "nrw_vs_baseline_roll6h", "nrw_vs_baseline_roll12h", "nrw_vs_baseline_roll24h",
        "temp_c", "hod", "dow", "is_weekend", "is_night",
        "n_connections", "pipe_length_km", "avg_pipe_age_years", "nominal_pressure_bar", "base_flow_m3h",
    ]
    return f.select(*keep)


def build_demand_features(spark, zone_hourly, zones):
    base = (
        zone_hourly.where("hour_complete")
        .join(zones.drop("zone_name", "district"), "zone_id")
        .withColumn("demand_ratio", F.col("billed_m3h") / F.col("base_flow_m3h"))
    )
    f = base
    for hrs in (1, 2, 3, 24, 168):
        f = f.join(shifted(base, hrs, ["demand_ratio"], f"lag{hrs}h"), ["zone_id", "hour_ts"], "left")
    nxt = base.select(
        "zone_id", (F.col("hour_ts") - F.expr("INTERVAL 1 HOUR")).alias("hour_ts"), F.col("demand_ratio").alias("target_ratio_next_h")
    )
    f = f.join(nxt, ["zone_id", "hour_ts"], "left")
    w24 = Window.partitionBy("zone_id").orderBy(F.col("hour_ts").cast("long")).rangeBetween(-23 * 3600, 0)
    f = (
        f.withColumn("demand_roll_mean_24h", F.avg("demand_ratio").over(w24))
        .withColumn("hod", F.hour("hour_ts"))
        .withColumn("hod_next", (F.hour("hour_ts") + 1) % 24)
        .withColumn("dow", F.dayofweek("hour_ts"))
        .withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
        .withColumn("month", F.month("hour_ts"))
    )
    return f.select(
        "zone_id", "hour_ts", "demand_ratio", "target_ratio_next_h",
        "demand_ratio_lag1h", "demand_ratio_lag2h", "demand_ratio_lag3h", "demand_ratio_lag24h", "demand_ratio_lag168h",
        "demand_roll_mean_24h", "temp_c", "hod", "hod_next", "dow", "is_weekend", "month",
        "n_connections", "base_flow_m3h",
    )


def main() -> None:
    config.ensure_dirs()
    spark = build_spark("hydro-04-gold")
    readings = read_delta(spark, config.SILVER / "sensor_readings")
    zones = read_delta(spark, config.SILVER / "dim_zones")
    leaks = read_delta(spark, config.SILVER / "leak_events")

    zone_hourly = build_zone_hourly(spark, readings, zones)
    write_delta(zone_hourly, G / "zone_hourly")
    zone_hourly = read_delta(spark, G / "zone_hourly")  # coupe le lineage : plus rapide pour la suite
    print(f"[gold] zone_hourly : {zone_hourly.count():,} lignes")

    labels = build_labels(spark, zone_hourly.where("hour_complete"), leaks).cache()
    write_delta(labels, G / "leak_labels")

    cube = build_cube(spark, zone_hourly, labels)
    write_delta(cube, G / "cube_nrw")
    print(f"[gold] cube_nrw : {cube.count():,} lignes (CUBE district x zone x jour)")

    fl = build_leak_features(spark, zone_hourly, zones, labels)
    write_delta(fl, G / "features_leak")
    stats = fl.where("label_mature").agg(F.count("*").alias("n"), F.sum("label_leak").alias("pos")).first()
    print(f"[gold] features_leak : {fl.count():,} lignes ; etiquetees={stats.n:,} dont fuites={stats.pos:,} ({stats.pos / max(stats.n, 1):.1%})")

    fd = build_demand_features(spark, zone_hourly, zones)
    write_delta(fd, G / "features_demand")
    print(f"[gold] features_demand : {fd.count():,} lignes")
    spark.stop()


if __name__ == "__main__":
    main()
