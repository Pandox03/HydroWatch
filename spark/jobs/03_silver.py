"""SILVER : donnees nettoyees, typees, dedupliquees et conformes (RGPD).

Cette etape est aussi la *couche de service de la reconciliation Lambda* : les mesures du chemin batch
(historique SCADA) et du chemin speed (Kafka) sont unifiees ; en cas de doublon (meme capteur, meme
minute), la version batch - recalculee, donc plus fiable - prevaut, puis la plus recente.

Les tables sont ecrites dans un espace de *staging* : Great Expectations (ge/validate_silver.py)
valide ce staging a l'entree de Silver, puis scripts/promote_silver.py le promeut.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from hydrowatch import config  # noqa: E402
from hydrowatch.lake import build_spark, is_delta, read_delta, write_delta  # noqa: E402
from hydrowatch.quality import reject_reason  # noqa: E402

STG = config.SILVER_STAGING

LEAK_AFTER = T.StructType(
    [
        T.StructField("leak_id", T.StringType()),
        T.StructField("zone_id", T.StringType()),
        T.StructField("pipe_id", T.StringType()),
        T.StructField("started_at", T.LongType()),
        T.StructField("detected_at", T.LongType()),
        T.StructField("repaired_at", T.LongType()),
        T.StructField("flow_loss_m3h", T.DoubleType()),
        T.StructField("severity", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("technician_name", T.StringType()),
        T.StructField("intervention_address", T.StringType()),
    ]
)
DEBEZIUM_ENVELOPE = T.StructType(
    [
        T.StructField("before", LEAK_AFTER),
        T.StructField("after", LEAK_AFTER),
        T.StructField("op", T.StringType()),
        T.StructField("ts_ms", T.LongType()),
    ]
)


def build_dims(spark):
    z = read_delta(spark, config.BRONZE / "ref_zones")
    dim_zones = z.select(
        "zone_id",
        "zone_name",
        "district",
        F.col("latitude").cast("double"),
        F.col("longitude").cast("double"),
        F.col("n_connections").cast("int"),
        F.col("pipe_length_km").cast("double"),
        F.col("avg_pipe_age_years").cast("double"),
        (F.lower(F.col("has_reservoir")) == "true").alias("has_reservoir"),
        F.col("nominal_pressure_bar").cast("double"),
        F.col("base_flow_m3h").cast("double"),
        F.col("baseline_loss_frac").cast("double"),
    ).dropDuplicates(["zone_id"])
    s = read_delta(spark, config.BRONZE / "ref_sensors")
    dim_sensors = s.select("sensor_id", "zone_id", "sensor_type", "unit", "location").dropDuplicates(["sensor_id"])
    return dim_zones, dim_sensors


def build_readings(spark, dim_zones, dim_sensors):
    cols = ["event_id", "sensor_id", "event_ts", "value", "unit", "_source", "_ingestion_ts"]
    raw = read_delta(spark, config.BRONZE / "sensor_readings_batch").select(*cols)
    stream_path = config.BRONZE / "sensor_readings_stream"
    if is_delta(stream_path):
        raw = raw.unionByName(read_delta(spark, stream_path).select(*cols))

    typed = raw.withColumn("event_time", F.to_timestamp("event_ts")).withColumn("value", F.col("value").cast("double"))
    zone_ref = dim_zones.select("zone_id", "base_flow_m3h", "nominal_pressure_bar")
    joined = (
        typed.drop("unit")
        .join(F.broadcast(dim_sensors.select("sensor_id", "zone_id", "sensor_type", "unit")), "sensor_id", "left")
        .join(F.broadcast(zone_ref), "zone_id", "left")
    )
    reason = (
        F.when(F.col("sensor_id").isNull() | F.col("event_time").isNull(), F.lit("MALFORMED"))
        .when(F.col("sensor_type").isNull(), F.lit("UNKNOWN_SENSOR"))
        .otherwise(
            reject_reason(F.col("sensor_type"), F.col("value"), F.col("base_flow_m3h"), F.col("nominal_pressure_bar"))
        )
    )
    flagged = joined.withColumn("reject_reason", reason)

    quarantine = flagged.where(F.col("reject_reason").isNotNull()).select(
        "event_id", "sensor_id", "event_ts", "value", "sensor_type", "_source", "_ingestion_ts", "reject_reason"
    )

    # Dedup : batch prioritaire (recalcul), puis ingestion la plus recente
    rank = Window.partitionBy("sensor_id", "event_time").orderBy(
        F.when(F.col("_source") == "batch_scada", 1).otherwise(2), F.col("_ingestion_ts").desc()
    )
    silver = (
        flagged.where(F.col("reject_reason").isNull())
        .withColumn("_rn", F.row_number().over(rank))
        .where(F.col("_rn") == 1)
        .select(
            "event_id",
            "sensor_id",
            "zone_id",
            "sensor_type",
            F.col("event_time").alias("event_ts"),
            F.to_date("event_time").alias("event_date"),
            "value",
            "unit",
            "_source",
            "_ingestion_ts",
        )
    )
    return silver, quarantine


def build_leak_events(spark):
    """Etat courant de chaque fuite : le flux CDC (Debezium) prevaut sur le chargement initial CSV."""
    b = read_delta(spark, config.BRONZE / "ref_leak_events_batch")
    batch = b.select(
        "leak_id",
        "zone_id",
        "pipe_id",
        F.to_timestamp("started_at").alias("started_at"),
        F.to_timestamp("detected_at").alias("detected_at"),
        F.to_timestamp("repaired_at").alias("repaired_at"),
        F.col("flow_loss_m3h").cast("double").alias("flow_loss_m3h"),
        "severity",
        "status",
        "technician_name",
        "intervention_address",
        F.lit(2).alias("_origin_rank"),
        F.col("_ingestion_ts").alias("_event_ts"),
        F.lit("batch").alias("_op"),
    )
    out = batch
    cdc_path = config.BRONZE / "cdc_leak_events"
    if is_delta(cdc_path):
        c = (
            read_delta(spark, cdc_path)
            .where(F.col("_raw_payload").isNotNull())
            .select(F.from_json("_raw_payload", DEBEZIUM_ENVELOPE).alias("e"), "_kafka_offset")
            .where(F.col("e.op").isNotNull())
        )
        row = F.when(F.col("e.op") == "d", F.col("e.before")).otherwise(F.col("e.after"))
        cdc = c.select(
            row.alias("r"), F.col("e.op").alias("_op"), F.timestamp_millis("e.ts_ms").alias("_event_ts"), "_kafka_offset"
        ).select(
            "r.leak_id",
            "r.zone_id",
            "r.pipe_id",
            F.timestamp_millis("r.started_at").alias("started_at"),
            F.timestamp_millis("r.detected_at").alias("detected_at"),
            F.timestamp_millis("r.repaired_at").alias("repaired_at"),
            "r.flow_loss_m3h",
            "r.severity",
            "r.status",
            "r.technician_name",
            "r.intervention_address",
            F.lit(1).alias("_origin_rank"),
            "_event_ts",
            "_op",
            "_kafka_offset",
        )
        out = out.withColumn("_kafka_offset", F.lit(None).cast("long")).unionByName(cdc)
    else:
        out = out.withColumn("_kafka_offset", F.lit(None).cast("long"))

    latest = Window.partitionBy("leak_id").orderBy(
        F.col("_origin_rank").asc(), F.col("_event_ts").desc(), F.col("_kafka_offset").desc_nulls_last()
    )
    current = out.withColumn("_rn", F.row_number().over(latest)).where((F.col("_rn") == 1) & (F.col("_op") != "d"))

    # RGPD : pseudonymisation du technicien, suppression de l'adresse d'intervention (la zone suffit)
    return current.select(
        "leak_id",
        "zone_id",
        "pipe_id",
        "started_at",
        "detected_at",
        "repaired_at",
        "flow_loss_m3h",
        "severity",
        "status",
        F.substring(F.sha2(F.concat(F.lit(config.PSEUDO_SALT), F.col("technician_name")), 256), 1, 16).alias(
            "technician_id"
        ),
        F.col("_origin_rank").alias("_origin_rank"),
    ).withColumn("_origin", F.when(F.col("_origin_rank") == 1, "cdc").otherwise("batch")).drop("_origin_rank")


def main() -> None:
    config.ensure_dirs()
    spark = build_spark("hydro-03-silver")

    dim_zones, dim_sensors = build_dims(spark)
    silver, quarantine = build_readings(spark, dim_zones, dim_sensors)
    leaks = build_leak_events(spark)

    write_delta(dim_zones, STG / "dim_zones")
    write_delta(dim_sensors, STG / "dim_sensors")
    write_delta(leaks, STG / "leak_events")
    write_delta(quarantine, STG / "quarantine_sensor_readings")
    write_delta(silver, STG / "sensor_readings", partition_by=["event_date"])

    # Rapport qualite (observabilite de la couche)
    n_batch = read_delta(spark, config.BRONZE / "sensor_readings_batch").count()
    stream_path = config.BRONZE / "sensor_readings_stream"
    n_stream = read_delta(spark, stream_path).count() if is_delta(stream_path) else 0
    s = read_delta(spark, STG / "sensor_readings")
    n_silver = s.count()
    by_source = {r["_source"]: r["n"] for r in s.groupBy("_source").agg(F.count("*").alias("n")).collect()}
    q = read_delta(spark, STG / "quarantine_sensor_readings")
    reasons = {r["reject_reason"]: r["n"] for r in q.groupBy("reject_reason").agg(F.count("*").alias("n")).collect()}
    n_quarantine = sum(reasons.values())
    report = {
        "bronze_batch_rows": n_batch,
        "bronze_stream_rows": n_stream,
        "bronze_total": n_batch + n_stream,
        "silver_rows": n_silver,
        "silver_rows_by_source": by_source,
        "quarantine_rows": n_quarantine,
        "quarantine_by_reason": reasons,
        "duplicates_removed": n_batch + n_stream - n_quarantine - n_silver,
        "leak_events": read_delta(spark, STG / "leak_events").count(),
    }
    config.REPORTS.mkdir(parents=True, exist_ok=True)
    (config.REPORTS / "silver_quality.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps(report, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
