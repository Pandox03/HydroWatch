"""Acces MySQL (referentiel, interventions, sorties temps reel pour Grafana)."""
from __future__ import annotations

import time
from contextlib import contextmanager

import pymysql

from . import config


def connect(retries: int = 30, delay: float = 2.0) -> pymysql.connections.Connection:
    last = None
    for _ in range(retries):
        try:
            return pymysql.connect(
                host=config.MYSQL_HOST,
                port=config.MYSQL_PORT,
                user=config.MYSQL_USER,
                password=config.MYSQL_PASSWORD,
                database=config.MYSQL_DB,
                autocommit=True,
                charset="utf8mb4",
            )
        except pymysql.err.OperationalError as exc:  # MySQL pas encore pret
            last = exc
            time.sleep(delay)
    raise RuntimeError(f"MySQL injoignable : {last}")


@contextmanager
def cursor():
    conn = connect()
    try:
        with conn.cursor() as cur:
            yield cur
    finally:
        conn.close()


RT_METRICS_COLS = [
    "zone_id",
    "window_start",
    "window_end",
    "processed_at",
    "flow_in_m3h",
    "billed_m3h",
    "excess_flow_m3h",
    "excess_ratio",
    "nrw_pct",
    "pressure_avg_bar",
    "pressure_min_bar",
    "n_readings",
    "alert_level",
    "alert_type",
]


def upsert_rt_metrics(rows: list[tuple]) -> None:
    if not rows:
        return
    cols = ", ".join(RT_METRICS_COLS)
    ph = ", ".join(["%s"] * len(RT_METRICS_COLS))
    upd = ", ".join(f"{c}=VALUES({c})" for c in RT_METRICS_COLS if c not in ("zone_id", "window_start"))
    sql = f"INSERT INTO rt_zone_metrics ({cols}) VALUES ({ph}) ON DUPLICATE KEY UPDATE {upd}"
    with cursor() as cur:
        cur.executemany(sql, rows)


def insert_pipeline_stats(batch_id: int, rows: int, avg_latency_ms: float, max_latency_ms: float) -> None:
    with cursor() as cur:
        cur.execute(
            "INSERT INTO rt_pipeline_stats (batch_id, batch_ts, rows_ingested, avg_latency_ms, max_latency_ms) "
            "VALUES (%s, NOW(3), %s, %s, %s)",
            (batch_id, rows, avg_latency_ms, max_latency_ms),
        )
