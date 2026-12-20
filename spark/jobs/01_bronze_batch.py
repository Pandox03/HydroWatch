"""BRONZE (chemin batch) : charge l'historique SCADA et les referentiels, tels que recus.

Aucune transformation metier : on ajoute seulement la source, l'horodatage d'ingestion et le
fichier d'origine (tracabilite / lineage). Idempotent : le chemin batch est recalcule en entier.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from hydrowatch import config  # noqa: E402
from hydrowatch.lake import build_spark, write_delta  # noqa: E402


def with_meta(df, source: str):
    return (
        df.withColumn("_source", F.lit(source))
        .withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_input_file", F.input_file_name())
    )


def main() -> None:
    config.ensure_dirs()
    spark = build_spark("hydro-01-bronze-batch")

    readings_path = config.BATCH_DIR / "sensor_readings"
    if not readings_path.exists():
        sys.exit(f"Historique absent : {readings_path} -> lancer ingestion/generate_history.py")

    # Telemetrie brute (event_ts reste une chaine ISO-8601, comme recue du SCADA)
    raw = spark.read.option("basePath", str(readings_path)).parquet(str(readings_path))
    bronze = with_meta(raw, "batch_scada")
    write_delta(bronze, config.BRONZE / "sensor_readings_batch", partition_by=["date"])
    n = spark.read.format("delta").load(str(config.BRONZE / "sensor_readings_batch")).count()
    print(f"[bronze] sensor_readings_batch : {n:,} lignes")

    # Referentiels (tout en chaines : le typage est fait en Silver)
    for name, target in [
        ("zones.csv", "ref_zones"),
        ("sensors.csv", "ref_sensors"),
        ("leak_events.csv", "ref_leak_events_batch"),
    ]:
        p = config.REFERENCE_DIR / name
        df = spark.read.option("header", True).option("inferSchema", False).csv(str(p))
        write_delta(with_meta(df, f"batch_file:{name}"), config.BRONZE / target)
        print(f"[bronze] {target} : {df.count():,} lignes")

    spark.stop()


if __name__ == "__main__":
    main()
