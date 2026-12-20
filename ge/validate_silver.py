"""Great Expectations : porte qualite a l'ENTREE de la couche Silver.

Valide le staging (data/lakehouse/silver_staging). Si tout est conforme, ecrit le marqueur `_VALIDATED`
que `scripts/promote_silver.py` exige avant de promouvoir le staging en Silver. Sinon : code retour 2
(la tache Airflow echoue et Silver n'est PAS mise a jour).

Usage :  python ge/validate_silver.py [--max-rows 1500000]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

# Pas de telemetrie externe (confidentialite) ni de barres de progression dans les logs Airflow
os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")
os.environ.setdefault("TQDM_DISABLE", "1")

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import great_expectations as gx  # noqa: E402
import pyarrow as pa  # noqa: E402
from deltalake import DeltaTable  # noqa: E402

from hydrowatch import config  # noqa: E402

STG = config.SILVER_STAGING
MAX_QUARANTINE_RATE = 0.02  # SLA : au plus 2 % de mesures rejetees
RESULTS: list[dict] = []


def table(name: str, columns: list[str] | None = None) -> pa.Table:
    return DeltaTable(str(STG / name)).to_pyarrow_dataset().to_table(columns=columns)


def record(table_name: str, expectation: str, success: bool, detail: str = "") -> None:
    RESULTS.append({"table": table_name, "expectation": expectation, "success": bool(success), "detail": detail})
    flag = "PASS" if success else "FAIL"
    print(f"  [{flag}] {table_name:<18} {expectation}  {detail}")


class Validator:
    """Petit adaptateur autour de l'API Great Expectations 1.x (batch pandas en memoire)."""

    def __init__(self) -> None:
        self.ctx = gx.get_context(mode="ephemeral")
        self.source = self.ctx.data_sources.add_pandas("hydrowatch_silver")
        self._i = 0

    def run(self, label: str, df, *expectations) -> None:
        self._i += 1
        asset = self.source.add_dataframe_asset(f"{label}_{self._i}")
        batch = asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": df})
        for exp in expectations:
            res = batch.validate(exp)
            r = res.result or {}
            detail = ""
            if not res.success:
                detail = f"unexpected={r.get('unexpected_count', r.get('observed_value', '?'))}"
            record(label, type(exp).__name__.replace("Expect", "expect_").lower(), res.success, detail)


def validate_readings(v: Validator, max_rows: int, zone_ids: set[str]) -> None:
    cols = ["sensor_id", "zone_id", "sensor_type", "event_ts", "value"]
    t = table("sensor_readings", cols)
    n = t.num_rows
    # Unicite (sensor_id, event_ts) sur la totalite des lignes (pyarrow, pas d'echantillonnage)
    uniq = t.group_by(["sensor_id", "event_ts"]).aggregate([]).num_rows
    record("sensor_readings", "composite key (sensor_id,event_ts) unique", uniq == n, f"rows={n:,} distinct={uniq:,}")

    df = t.to_pandas()
    if len(df) > max_rows:
        df = df.sample(n=max_rows, random_state=0)
    E = gx.expectations
    v.run(
        "sensor_readings",
        df,
        E.ExpectTableRowCountToBeBetween(min_value=1),
        E.ExpectColumnValuesToNotBeNull(column="sensor_id"),
        E.ExpectColumnValuesToNotBeNull(column="zone_id"),
        E.ExpectColumnValuesToNotBeNull(column="event_ts"),
        E.ExpectColumnValuesToNotBeNull(column="value"),
        E.ExpectColumnValuesToBeInSet(
            column="sensor_type", value_set=["FLOW_IN", "BILLED_FLOW", "PRESSURE", "LEVEL", "TEMPERATURE"]
        ),
        E.ExpectColumnValuesToBeInSet(column="zone_id", value_set=sorted(zone_ids | {"NET"})),
    )
    for kind, lo, hi in [("PRESSURE", 0, 15), ("LEVEL", 0, 100), ("TEMPERATURE", -15, 50), ("FLOW_IN", 0, 5000), ("BILLED_FLOW", 0, 5000)]:
        sub = df[df["sensor_type"] == kind]
        if len(sub):
            v.run(f"readings_{kind.lower()}", sub, E.ExpectColumnValuesToBeBetween(column="value", min_value=lo, max_value=hi))
    # Couverture : chaque zone du referentiel a des mesures
    v.run("readings_coverage", df, E.ExpectColumnDistinctValuesToContainSet(column="zone_id", value_set=sorted(zone_ids)))


def validate_leaks(v: Validator) -> None:
    df = table("leak_events").to_pandas()
    E = gx.expectations
    v.run(
        "leak_events",
        df,
        E.ExpectColumnValuesToNotBeNull(column="leak_id"),
        E.ExpectColumnValuesToBeUnique(column="leak_id"),
        E.ExpectColumnValuesToNotBeNull(column="started_at"),
        E.ExpectColumnValuesToBeInSet(column="status", value_set=["OPEN", "REPAIRED"]),
        E.ExpectColumnValuesToBeInSet(column="severity", value_set=["LOW", "MEDIUM", "HIGH"]),
        E.ExpectColumnValuesToBeBetween(column="flow_loss_m3h", min_value=0.0, max_value=5000, strict_min=True),
        E.ExpectColumnValuesToNotBeNull(column="technician_id"),
        E.ExpectColumnPairValuesAToBeGreaterThanB(column_A="detected_at", column_B="started_at", or_equal=True),
    )
    # RGPD : aucune donnee nominative ne doit atteindre Silver
    pii = [c for c in ("technician_name", "intervention_address") if c in df.columns]
    record("leak_events", "RGPD: no direct identifiers in Silver", not pii, f"found={pii}" if pii else "")


def validate_dims(v: Validator) -> set[str]:
    zones = table("dim_zones").to_pandas()
    E = gx.expectations
    v.run(
        "dim_zones",
        zones,
        E.ExpectColumnValuesToNotBeNull(column="zone_id"),
        E.ExpectColumnValuesToBeUnique(column="zone_id"),
        E.ExpectColumnValuesToBeBetween(column="nominal_pressure_bar", min_value=1.0, max_value=10.0),
        E.ExpectColumnValuesToBeBetween(column="base_flow_m3h", min_value=0.0, strict_min=True),
    )
    sensors = table("dim_sensors").to_pandas()
    v.run("dim_sensors", sensors, E.ExpectColumnValuesToBeUnique(column="sensor_id"))
    return set(zones["zone_id"])


def check_quarantine_rate() -> None:
    q = table("quarantine_sensor_readings", ["reject_reason"]).num_rows
    s = DeltaTable(str(STG / "sensor_readings")).to_pyarrow_dataset().count_rows()
    rate = q / max(q + s, 1)
    record("quarantine", f"reject rate <= {MAX_QUARANTINE_RATE:.0%}", rate <= MAX_QUARANTINE_RATE, f"rate={rate:.3%} ({q:,}/{q + s:,})")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-rows", type=int, default=1_500_000, help="echantillon pour les controles GX par colonne")
    args = ap.parse_args()

    if not (STG / "sensor_readings").exists():
        print("Staging Silver absent : lancer spark/jobs/03_silver.py d'abord.")
        sys.exit(1)

    marker = STG / "_VALIDATED"
    marker.unlink(missing_ok=True)

    print(f"Great Expectations {gx.__version__} - validation du staging Silver")
    v = Validator()
    zone_ids = validate_dims(v)
    validate_readings(v, args.max_rows, zone_ids)
    validate_leaks(v)
    check_quarantine_rate()

    failed = [r for r in RESULTS if not r["success"]]
    report = {
        "validated_at": datetime.now(timezone.utc).isoformat(),
        "total": len(RESULTS),
        "passed": len(RESULTS) - len(failed),
        "failed": len(failed),
        "success": not failed,
        "results": RESULTS,
    }
    config.REPORTS.mkdir(parents=True, exist_ok=True)
    (config.REPORTS / "ge_validation.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(f"\n{report['passed']}/{report['total']} controles OK")
    if failed:
        print("ECHEC qualite : Silver n'est pas mis a jour.")
        sys.exit(2)
    marker.write_text(report["validated_at"], encoding="utf-8")
    print("OK qualite : staging marque _VALIDATED.")


if __name__ == "__main__":
    main()
