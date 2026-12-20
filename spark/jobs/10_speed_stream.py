"""SPEED LAYER (Lambda) : Kafka -> Spark Structured Streaming -> Bronze + vue temps reel.

Deux requetes continues :
  1. bronze_stream : ecrit chaque message Kafka tel que recu dans Bronze (Delta, append idempotent)
                     + mesure la latence de bout en bout (-> MySQL, monitoring Grafana).
  2. rt_metrics    : agrege par zone sur fenetres de 5 min (mediane des debits, pression), applique des
                     regles d'alerte (fuite suspectee / basse pression) et publie la vue temps reel
                     (-> Gold Delta + MySQL pour Grafana).
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from hydrowatch import config, mysql_io  # noqa: E402
from hydrowatch.lake import build_spark  # noqa: E402
from hydrowatch.quality import reject_reason  # noqa: E402

BRONZE_PATH = str(config.BRONZE / "sensor_readings_stream")
GOLD_RT_PATH = str(config.GOLD / "rt_zone_metrics")
TRIGGER = "10 seconds"

# Regles d'alerte temps reel (calibrees sur le modele de zone : compteurs abonnes ~3 % sous-comptes)
METER_CALIBRATION = 0.97
EXCESS_WARN, EXCESS_CRIT = 0.07, 0.15  # surplus d'eau non expliquee / debit moyen de zone
PRESSURE_WARN_BAR, PRESSURE_CRIT_BAR = 1.5, 1.0
MIN_READINGS = 15  # fenetre trop incomplete -> pas d'alerte

SENSOR_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("sensor_id", T.StringType()),
        T.StructField("event_ts", T.StringType()),
        T.StructField("value", T.DoubleType()),
        T.StructField("unit", T.StringType()),
        T.StructField("producer", T.StringType()),
    ]
)


def read_kafka(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.TOPIC_SENSORS)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 200000)
        .option("failOnDataLoss", "false")
        .load()
    )


def parse(df):
    payload = F.col("value").cast("string")
    return df.select(
        F.from_json(payload, SENSOR_SCHEMA).alias("m"),
        payload.alias("_raw_payload"),
        F.col("key").cast("string").alias("_kafka_key"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_ts"),
    )


def load_static(spark):
    ref = config.REFERENCE_DIR
    zones = (
        spark.read.option("header", True).csv(str(ref / "zones.csv"))
        .select(
            "zone_id",
            F.col("base_flow_m3h").cast("double"),
            F.col("baseline_loss_frac").cast("double"),
            F.col("nominal_pressure_bar").cast("double"),
        )
    )
    sensors = spark.read.option("header", True).csv(str(ref / "sensors.csv")).select("sensor_id", "sensor_type")
    sensor_zone = spark.read.option("header", True).csv(str(ref / "sensors.csv")).select("sensor_id", "zone_id")
    return zones, sensors.join(sensor_zone, "sensor_id")


def start_bronze(spark):
    def process(batch_df, batch_id: int) -> None:
        batch_df = batch_df.persist()
        n = batch_df.count()
        if n == 0:
            batch_df.unpersist()
            return
        out = (
            batch_df.select(
                "m.*",
                "_raw_payload",
                "_kafka_key",
                "_kafka_partition",
                "_kafka_offset",
                "_kafka_ts",
                F.lit("stream_kafka").alias("_source"),
                F.current_timestamp().alias("_ingestion_ts"),
            )
        )
        # Ecriture idempotente : un micro-batch rejoue apres crash n'est pas duplique
        (
            out.write.format("delta")
            .mode("append")
            .option("txnAppId", "hydro_bronze_stream")
            .option("txnVersion", batch_id)
            .save(BRONZE_PATH)
        )
        lat = batch_df.agg(
            F.avg(F.unix_millis(F.current_timestamp()) - F.unix_millis("_kafka_ts")).alias("avg_ms"),
            F.max(F.unix_millis(F.current_timestamp()) - F.unix_millis("_kafka_ts")).alias("max_ms"),
        ).first()
        batch_df.unpersist()
        try:
            mysql_io.insert_pipeline_stats(batch_id, n, float(lat.avg_ms or 0), float(lat.max_ms or 0))
        except Exception as exc:  # le monitoring ne doit jamais casser l'ingestion
            print(f"[bronze] stats MySQL ignorees : {exc}")
        print(f"[bronze] batch {batch_id} : {n} messages, latence moy. {lat.avg_ms:.0f} ms", flush=True)

    return (
        parse(read_kafka(spark))
        .writeStream.foreachBatch(process)
        .option("checkpointLocation", str(config.CHECKPOINTS / "bronze_stream"))
        .trigger(processingTime=TRIGGER)
        .queryName("bronze_stream")
        .start()
    )


def start_rt_metrics(spark, zones, sensor_dim):
    parsed = parse(read_kafka(spark)).select("m.*")
    typed = (
        parsed.where(F.col("sensor_id").isNotNull() & F.col("value").isNotNull())
        .withColumn("event_time", F.to_timestamp("event_ts"))
        .where(F.col("event_time").isNotNull())
        .join(F.broadcast(sensor_dim), "sensor_id")
        .join(F.broadcast(zones), "zone_id", "left")
    )
    valid = typed.where(
        reject_reason(F.col("sensor_type"), F.col("value"), F.col("base_flow_m3h"), F.col("nominal_pressure_bar")).isNull()
        & (F.col("zone_id") != "NET")
    )

    def flow_median(kind: str):
        return F.expr(f"percentile_approx(CASE WHEN sensor_type = '{kind}' THEN value END, 0.5)")

    agg = (
        valid.withWatermark("event_time", "2 minutes")
        .groupBy(F.window("event_time", "5 minutes"), "zone_id")
        .agg(
            flow_median("FLOW_IN").alias("flow_in_m3h"),
            flow_median("BILLED_FLOW").alias("billed_m3h"),
            F.avg(F.when(F.col("sensor_type") == "PRESSURE", F.col("value"))).alias("pressure_avg_bar"),
            F.min(F.when(F.col("sensor_type") == "PRESSURE", F.col("value"))).alias("pressure_min_bar"),
            F.count("*").alias("n_readings"),
        )
    )

    def process(batch_df, batch_id: int) -> None:
        if batch_df.limit(1).count() == 0:
            return
        enriched = (
            batch_df.select(
                "zone_id",
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "flow_in_m3h",
                "billed_m3h",
                "pressure_avg_bar",
                "pressure_min_bar",
                "n_readings",
            )
            .join(F.broadcast(zones), "zone_id", "left")
            .withColumn(
                "excess_flow_m3h",
                F.col("flow_in_m3h") - F.col("billed_m3h") / METER_CALIBRATION - F.col("base_flow_m3h") * F.col("baseline_loss_frac"),
            )
            .withColumn("excess_ratio", F.col("excess_flow_m3h") / F.col("base_flow_m3h"))
            .withColumn("nrw_pct", (F.col("flow_in_m3h") - F.col("billed_m3h")) / F.col("flow_in_m3h") * 100)
            .withColumn("complete", F.col("n_readings") >= MIN_READINGS)
            .withColumn(
                "alert_level",
                F.when(~F.col("complete"), "OK")
                .when((F.col("excess_ratio") >= EXCESS_CRIT) | (F.col("pressure_min_bar") < PRESSURE_CRIT_BAR), "CRITICAL")
                .when((F.col("excess_ratio") >= EXCESS_WARN) | (F.col("pressure_min_bar") < PRESSURE_WARN_BAR), "WARNING")
                .otherwise("OK"),
            )
            .withColumn(
                "alert_type",
                F.when(F.col("alert_level") == "OK", "NONE")
                .when(F.col("excess_ratio") >= EXCESS_WARN, "LEAK_SUSPECTED")
                .otherwise("LOW_PRESSURE"),
            )
            .withColumn("processed_at", F.current_timestamp())
            .select(
                "zone_id", "window_start", "window_end", "processed_at", "flow_in_m3h", "billed_m3h",
                "excess_flow_m3h", "excess_ratio", "nrw_pct", "pressure_avg_bar", "pressure_min_bar",
                "n_readings", "alert_level", "alert_type",
            )
            .persist()
        )
        # Gold temps reel (Delta, append : la derniere ligne par (zone, fenetre) fait foi)
        enriched.write.format("delta").mode("append").save(GOLD_RT_PATH)
        rows = [
            tuple(None if (isinstance(v, float) and v != v) else v for v in (r[c] for c in mysql_io.RT_METRICS_COLS))
            for r in enriched.collect()
        ]
        try:
            mysql_io.upsert_rt_metrics(rows)
        except Exception as exc:
            print(f"[rt] upsert MySQL en echec : {exc}")
        n_alert = sum(1 for r in rows if r[12] != "OK")
        print(f"[rt] batch {batch_id} : {len(rows)} fenetres zone, {n_alert} alertes", flush=True)
        enriched.unpersist()

    return (
        agg.writeStream.foreachBatch(process)
        .outputMode("update")
        .option("checkpointLocation", str(config.CHECKPOINTS / "rt_metrics"))
        .trigger(processingTime=TRIGGER)
        .queryName("rt_metrics")
        .start()
    )


def main() -> None:
    config.ensure_dirs()
    while not (config.REFERENCE_DIR / "zones.csv").exists():
        print("En attente du referentiel (ingestion/generate_history.py)...", flush=True)
        time.sleep(5)

    spark = build_spark("hydro-10-speed-layer", kafka=True, ui=True)
    zones, sensor_dim = load_static(spark)
    q1 = start_bronze(spark)
    q2 = start_rt_metrics(spark, zones, sensor_dim)
    print(f"Speed layer demarre : {q1.name}, {q2.name} (topic {config.TOPIC_SENSORS})", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
