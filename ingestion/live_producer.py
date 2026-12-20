"""Producteur temps reel : emet la telemetrie des capteurs vers Kafka (topic hydro.sensors.raw).

* Un tick = `--step-minutes` minutes simulees (1 mesure / capteur / minute), emis toutes les `--interval` secondes.
* L'horloge simulee demarre a la fin de l'historique batch (continuite avec la couche batch).
* Cycle de vie des fuites cote operateurs, ecrit dans MySQL (=> CDC Debezium) :
    detection -> INSERT dans leak_events ; reparation -> UPDATE (repaired_at, status).
* Demo : `python ingestion/inject_leak.py --zone Z05 --fraction 0.25` declenche une fuite en direct.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hydrowatch import config, mysql_io  # noqa: E402
from hydrowatch.network import FIRST_NAMES, LAST_NAMES, STREETS  # noqa: E402
from hydrowatch.simulator import NO_FAULTS, Faults, simulate  # noqa: E402

INJECT_FILE = config.REFERENCE_DIR / "inject_leak.json"


class LeakLifecycle:
    """Reflete dans MySQL ce que les operateurs savent : declaration puis cloture des fuites."""

    def __init__(self, enabled: bool, history_end: pd.Timestamp, schedule: pd.DataFrame):
        self.enabled = enabled
        self.inserted = set(schedule.loc[schedule["detected_at"] <= history_end, "leak_id"])
        self.open = set(
            schedule.loc[(schedule["detected_at"] <= history_end) & (schedule["repaired_at"] > history_end), "leak_id"]
        )

    def sync(self, schedule: pd.DataFrame, now: pd.Timestamp) -> None:
        new = schedule[(schedule["detected_at"] <= now) & ~schedule["leak_id"].isin(self.inserted)]
        done = schedule[(schedule["repaired_at"] <= now) & schedule["leak_id"].isin(self.open | set(new["leak_id"]))]
        if not self.enabled or (new.empty and done.empty):
            self.inserted |= set(new["leak_id"])
            self.open = (self.open | set(new["leak_id"])) - set(done["leak_id"])
            return
        try:
            with mysql_io.cursor() as cur:
                for r in new.itertuples():
                    cur.execute(
                        "INSERT INTO leak_events (leak_id, zone_id, pipe_id, started_at, detected_at, repaired_at, "
                        "flow_loss_m3h, severity, status, technician_name, intervention_address) "
                        "VALUES (%s,%s,%s,%s,%s,NULL,%s,%s,'OPEN',%s,%s)",
                        (r.leak_id, r.zone_id, r.pipe_id, r.started_at.to_pydatetime(), r.detected_at.to_pydatetime(),
                         float(r.flow_loss_m3h), r.severity, r.technician_name, r.intervention_address),
                    )
                    print(f"[leak] DECLAREE {r.leak_id} zone={r.zone_id} perte={r.flow_loss_m3h} m3/h ({r.severity})", flush=True)
                for r in done.itertuples():
                    cur.execute(
                        "UPDATE leak_events SET repaired_at=%s, status='REPAIRED' WHERE leak_id=%s",
                        (r.repaired_at.to_pydatetime(), r.leak_id),
                    )
                    print(f"[leak] REPAREE  {r.leak_id} zone={r.zone_id}", flush=True)
            self.inserted |= set(new["leak_id"])
            self.open = (self.open | set(new["leak_id"])) - set(done["leak_id"])
        except Exception as exc:  # MySQL indisponible : on continue d'emettre la telemetrie
            print(f"[leak] MySQL indisponible, evenements reportes : {exc}", flush=True)


def maybe_inject(schedule: pd.DataFrame, zones: pd.DataFrame, clock: pd.Timestamp) -> pd.DataFrame:
    if not INJECT_FILE.exists():
        return schedule
    try:
        req = json.loads(INJECT_FILE.read_text(encoding="utf-8"))
        INJECT_FILE.unlink(missing_ok=True)
        z = zones[zones["zone_id"] == req["zone_id"]].iloc[0]
        frac = float(req.get("fraction", 0.25))
        row = {
            "leak_id": f"LX{int(time.time()) % 100000:05d}",
            "zone_id": z.zone_id,
            "pipe_id": f"{z.zone_id}-PIPE-999",
            "started_at": clock,
            "detected_at": clock + pd.Timedelta(minutes=float(req.get("detect_after_minutes", 25))),
            "repaired_at": clock + pd.Timedelta(hours=float(req.get("hours", 6))),
            "flow_loss_m3h": round(frac * z.base_flow_m3h, 2),
            "abrupt": True,
            "severity": "HIGH" if frac > 0.25 else ("MEDIUM" if frac > 0.10 else "LOW"),
            "technician_name": f"{FIRST_NAMES[int(time.time()) % 10]} {LAST_NAMES[int(time.time() / 7) % 10]}",
            "intervention_address": f"12 {STREETS[0]}, {z.district}",
        }
        print(f"[inject] fuite injectee zone={z.zone_id} {row['flow_loss_m3h']} m3/h a {clock}", flush=True)
        return pd.concat([schedule, pd.DataFrame([row])], ignore_index=True)
    except Exception as exc:
        print(f"[inject] demande invalide ignoree : {exc}", flush=True)
        return schedule


def make_producer(retries: int = 60):
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient

    conf = {"bootstrap.servers": config.KAFKA_BOOTSTRAP}
    admin = AdminClient(conf)
    for _ in range(retries):
        try:
            if config.TOPIC_SENSORS in admin.list_topics(timeout=5).topics:
                break
        except Exception:
            pass
        print(f"En attente de Kafka / topic {config.TOPIC_SENSORS}...", flush=True)
        time.sleep(3)
    return Producer({**conf, "linger.ms": 50, "compression.type": "lz4"})


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--interval", type=float, default=5.0, help="secondes reelles entre deux ticks")
    ap.add_argument("--step-minutes", type=int, default=1, help="minutes simulees par tick")
    ap.add_argument("--max-ticks", type=int, default=0, help="0 = infini")
    ap.add_argument("--start", type=str, default=None, help="horloge simulee initiale (defaut : fin de l'historique)")
    ap.add_argument("--replay-minutes", type=int, default=0, help="re-emet les N dernieres minutes de l'historique (demo de la reconciliation)")
    ap.add_argument("--no-db", action="store_true", help="ne pas ecrire les fuites dans MySQL (pas de CDC)")
    ap.add_argument("--clean", action="store_true", help="sans imperfections capteurs")
    args = ap.parse_args()

    ref = config.REFERENCE_DIR
    manifest = json.loads((ref / "manifest.json").read_text(encoding="utf-8"))
    seed = int(manifest["seed"])
    history_end = pd.Timestamp(manifest["history_end"])
    zones = pd.read_csv(ref / "zones.csv")
    sensors = pd.read_csv(ref / "sensors.csv")
    schedule = pd.read_parquet(ref / "leak_schedule_truth.parquet")
    for c in ("started_at", "detected_at", "repaired_at"):
        schedule[c] = pd.to_datetime(schedule[c])

    faults = NO_FAULTS if args.clean else Faults()
    clock = pd.Timestamp(args.start) if args.start else history_end
    lifecycle = LeakLifecycle(not args.no_db, history_end, schedule)
    producer = make_producer()
    topic = config.TOPIC_SENSORS

    def emit(df: pd.DataFrame, tag: str) -> int:
        for rec in df.to_dict("records"):
            rec["producer"] = tag
            producer.produce(topic, key=rec["sensor_id"], value=json.dumps(rec))
        producer.poll(0)
        return len(df)

    if args.replay_minutes:
        n = emit(simulate(zones, sensors, schedule, clock - pd.Timedelta(minutes=args.replay_minutes), args.replay_minutes, seed + 1, faults), "hydro-sim-replay")
        producer.flush()
        print(f"[replay] {n} mesures rejouees sur {args.replay_minutes} min avant {clock}", flush=True)

    print(f"Producteur demarre : horloge simulee {clock}, 1 tick = {args.step_minutes} min / {args.interval}s -> {topic}", flush=True)
    tick = 0
    while args.max_ticks == 0 or tick < args.max_ticks:
        t0 = time.time()
        schedule = maybe_inject(schedule, zones, clock)
        df = simulate(zones, sensors, schedule, clock, args.step_minutes, seed, faults)
        n = emit(df, "hydro-sim-1")
        clock += pd.Timedelta(minutes=args.step_minutes)
        lifecycle.sync(schedule, clock)
        producer.flush(5)
        tick += 1
        if tick % 6 == 1:
            print(f"[tick {tick}] {clock}  {n} mesures", flush=True)
        time.sleep(max(0.0, args.interval - (time.time() - t0)))
    producer.flush()


if __name__ == "__main__":
    main()
