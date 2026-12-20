"""Charge le referentiel reseau et les interventions connues dans MySQL (source du CDC Debezium).

A lancer apres generate_history.py. Idempotent (TRUNCATE + INSERT). Si Debezium est deja enregistre,
chaque ligne insere apparait dans Kafka (topic hydro.hydro.leak_events).
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hydrowatch import config, mysql_io  # noqa: E402


def rows(df: pd.DataFrame, cols: list[str]) -> list[tuple]:
    out = []
    for rec in df[cols].itertuples(index=False):
        out.append(tuple(None if (v is None or (isinstance(v, float) and v != v) or v is pd.NaT) else v for v in rec))
    return out


def insert(cur, table: str, df: pd.DataFrame, cols: list[str]) -> None:
    sql = f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})"
    cur.executemany(sql, rows(df, cols))
    print(f"  {table:<12} {len(df):>5} lignes")


def main() -> None:
    ref = config.REFERENCE_DIR
    zones = pd.read_csv(ref / "zones.csv")
    zones["has_reservoir"] = zones["has_reservoir"].astype(int)
    sensors = pd.read_csv(ref / "sensors.csv")
    leaks = pd.read_csv(ref / "leak_events.csv")
    leaks = leaks.astype(object).where(leaks.notna(), None)

    with mysql_io.cursor() as cur:
        # DELETE (et non TRUNCATE, qui exige le privilege DROP que le compte applicatif n'a pas)
        for t in ("zones", "sensors", "leak_events"):
            cur.execute(f"DELETE FROM {t}")
        insert(cur, "zones", zones, list(zones.columns))
        insert(cur, "sensors", sensors, list(sensors.columns))
        insert(
            cur,
            "leak_events",
            leaks,
            [
                "leak_id", "zone_id", "pipe_id", "started_at", "detected_at", "repaired_at", "flow_loss_m3h",
                "severity", "status", "technician_name", "intervention_address",
            ],
        )
    print("Referentiel charge dans MySQL.")


if __name__ == "__main__":
    main()
