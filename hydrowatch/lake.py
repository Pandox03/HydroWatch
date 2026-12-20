"""Helpers Spark / Delta Lake partages par tous les jobs."""
from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

SPARK_VERSION = os.environ.get("HYDRO_SPARK_VERSION", "3.5.3")
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"


def build_spark(app_name: str, kafka: bool = False, ui: bool = False, extra_conf: dict | None = None) -> SparkSession:
    """Session Spark locale avec Delta Lake (et connecteur Kafka si demande)."""
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.ui.enabled", "true" if ui else "false")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    )
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PACKAGE] if kafka else None).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def is_delta(path: str | Path) -> bool:
    return (Path(path) / "_delta_log").exists()


def read_delta(spark: SparkSession, path: str | Path) -> DataFrame:
    return spark.read.format("delta").load(str(path))


def write_delta(
    df: DataFrame,
    path: str | Path,
    mode: str = "overwrite",
    partition_by: list[str] | None = None,
) -> None:
    w = df.write.format("delta").mode(mode).option("overwriteSchema", "true" if mode == "overwrite" else "false")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.save(str(path))
