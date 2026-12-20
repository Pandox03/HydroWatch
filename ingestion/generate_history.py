"""Genere l'historique batch (export SCADA) + les referentiels du reseau.

Sorties dans data/ :
  batch/sensor_readings/date=YYYY-MM-DD/part-0.parquet   telemetrie brute (1 min / capteur)
  reference/zones.csv, sensors.csv                        referentiel reseau
  reference/leak_events.csv                               fuites connues a la fin de l'historique
  reference/leak_schedule_truth.parquet                   verite terrain (utilisee par le simulateur live)
  reference/manifest.json                                 parametres de generation

Exemple :  python ingestion/generate_history.py --days 30 --zones 20
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hydrowatch import config  # noqa: E402
from hydrowatch.network import build_leak_schedule, build_sensors, build_zones, known_leaks_at  # noqa: E402
from hydrowatch.simulator import Faults, simulate  # noqa: E402

LIVE_HORIZON_DAYS = 60  # fuites planifiees apres la fin de l'historique, pour la partie temps reel


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--days", type=int, default=30, help="jours d'historique")
    ap.add_argument("--zones", type=int, default=20, help="nombre de zones (DMA)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--end", type=str, default=None, help="fin de l'historique (UTC, defaut : aujourd'hui 00:00)")
    ap.add_argument("--clean", action="store_true", help="supprime l'ancien historique avant generation")
    args = ap.parse_args()

    config.ensure_dirs()
    end = pd.Timestamp(args.end) if args.end else pd.Timestamp.utcnow().tz_localize(None).normalize()
    start = end - pd.Timedelta(days=args.days)

    if args.clean:
        shutil.rmtree(config.BATCH_DIR / "sensor_readings", ignore_errors=True)

    zones = build_zones(args.zones, args.seed)
    sensors = build_sensors(zones)
    schedule = build_leak_schedule(zones, start, end + pd.Timedelta(days=LIVE_HORIZON_DAYS), args.seed)

    ref = config.REFERENCE_DIR
    zones.to_csv(ref / "zones.csv", index=False)
    sensors.to_csv(ref / "sensors.csv", index=False)
    schedule.to_parquet(ref / "leak_schedule_truth.parquet", index=False)
    known = known_leaks_at(schedule, end)
    known.to_csv(ref / "leak_events.csv", index=False)

    out_root = config.BATCH_DIR / "sensor_readings"
    faults = Faults()
    total, t0 = 0, time.time()
    for d in range(args.days):
        day = start + pd.Timedelta(days=d)
        df = simulate(zones, sensors, schedule, day, 1440, seed=args.seed, faults=faults)
        part = out_root / f"date={day:%Y-%m-%d}"
        part.mkdir(parents=True, exist_ok=True)
        df.to_parquet(part / "part-0.parquet", index=False)
        total += len(df)
        print(f"  {day:%Y-%m-%d}  {len(df):>8,} lignes", flush=True)

    manifest = {
        "history_start": str(start),
        "history_end": str(end),
        "days": args.days,
        "zones": args.zones,
        "sensors": int(len(sensors)),
        "seed": args.seed,
        "rows": int(total),
        "leaks_total_in_schedule": int(len(schedule)),
        "leaks_known_at_end": int(len(known)),
    }
    (ref / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"\nOK : {total:,} mesures, {len(sensors)} capteurs, {len(known)} fuites connues "
          f"({time.time() - t0:.1f}s)\nManifest -> {ref / 'manifest.json'}")


if __name__ == "__main__":
    main()
