"""BRONZE (CDC) : capture les evenements Debezium de la table MySQL `leak_events` depuis Kafka.

On stocke l'enveloppe Debezium brute (JSON) avec ses metadonnees Kafka (topic/partition/offset).
Les evenements deja captures sont conserves (union + dedup par offset) : on ne perd rien meme si la
retention Kafka expire. Si le connecteur n'est pas deploye, le job se termine proprement.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from hydrowatch import config  # noqa: E402
from hydrowatch.lake import build_spark, is_delta, read_delta, write_delta  # noqa: E402

TARGET = config.BRONZE / "cdc_leak_events"

SCHEMA = T.StructType(
    [
        T.StructField("_kafka_topic", T.StringType()),
        T.StructField("_kafka_partition", T.IntegerType()),
        T.StructField("_kafka_offset", T.LongType()),
        T.StructField("_kafka_ts", T.TimestampType()),
        T.StructField("_kafka_key", T.StringType()),
        T.StructField("_raw_payload", T.StringType()),
        T.StructField("_source", T.StringType()),
        T.StructField("_ingestion_ts", T.TimestampType()),
    ]
)


def main() -> None:
    config.ensure_dirs()
    spark = build_spark("hydro-02-bronze-cdc", kafka=True)

    try:
        raw = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
            .option("subscribe", config.TOPIC_CDC_LEAKS)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )
        fresh = raw.select(
            F.col("topic").alias("_kafka_topic"),
            F.col("partition").alias("_kafka_partition"),
            F.col("offset").alias("_kafka_offset"),
            F.col("timestamp").alias("_kafka_ts"),
            F.col("key").cast("string").alias("_kafka_key"),
            F.col("value").cast("string").alias("_raw_payload"),
            F.lit("cdc_debezium_mysql").alias("_source"),
            F.current_timestamp().alias("_ingestion_ts"),
        )
        fresh.cache()
        n_new = fresh.count()
    except Exception as exc:  # topic absent : connecteur Debezium non deploye
        print(f"[bronze-cdc] topic indisponible ({type(exc).__name__}) -> table vide / inchangee")
        fresh, n_new = spark.createDataFrame([], SCHEMA), 0

    if is_delta(TARGET):
        merged = read_delta(spark, TARGET).unionByName(fresh, allowMissingColumns=True)
    else:
        merged = fresh
    merged = merged.dropDuplicates(["_kafka_topic", "_kafka_partition", "_kafka_offset"])
    write_delta(merged, TARGET)
    print(f"[bronze-cdc] {n_new} evenements lus, {read_delta(spark, TARGET).count()} au total")
    spark.stop()


if __name__ == "__main__":
    main()
