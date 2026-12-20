import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hydrowatch.network import build_leak_schedule, build_sensors, build_zones, known_leaks_at  # noqa: E402
from hydrowatch.simulator import NO_FAULTS, Faults, simulate  # noqa: E402

START = pd.Timestamp("2026-11-02 00:00")  # un lundi


@pytest.fixture(scope="module")
def net():
    zones = build_zones(4, seed=7)
    return zones, build_sensors(zones)


def _leak(zone_id: str, mag: float) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "leak_id": "LTEST",
                "zone_id": zone_id,
                "started_at": START + pd.Timedelta(hours=2),
                "repaired_at": START + pd.Timedelta(hours=20),
                "flow_loss_m3h": mag,
                "abrupt": True,
            }
        ]
    )


def _series(df: pd.DataFrame, sid: str) -> pd.Series:
    s = df[df.sensor_id == sid].drop_duplicates("event_ts")
    idx = pd.to_datetime(s.event_ts, utc=True).dt.tz_convert(None)
    return s.set_index(idx)["value"]


def test_event_id_matches_timestamp(net):
    zones, sensors = net
    df = simulate(zones, sensors, None, START, 5, faults=NO_FAULTS)
    row = df.iloc[0]
    epoch = int(row.event_id.split("|")[1])
    assert pd.Timestamp(epoch, unit="s") == pd.Timestamp(row.event_ts.replace("Z", ""))


def test_all_sensors_emit_every_minute_without_faults(net):
    zones, sensors = net
    df = simulate(zones, sensors, None, START, 10, faults=NO_FAULTS)
    assert len(df) == len(sensors) * 10
    assert df.event_id.is_unique


def test_leak_raises_inlet_flow_and_drops_pressure(net):
    zones, sensors = net
    z = zones.iloc[0]
    leak = _leak(z.zone_id, mag=0.3 * z.base_flow_m3h)
    base = simulate(zones, sensors, None, START, 1440, faults=NO_FAULTS)
    leaky = simulate(zones, sensors, leak, START, 1440, faults=NO_FAULTS)
    during = slice(START + pd.Timedelta(hours=4), START + pd.Timedelta(hours=18))
    d_flow = (_series(leaky, f"{z.zone_id}-FIN") - _series(base, f"{z.zone_id}-FIN")).loc[during].mean()
    d_pres = (_series(leaky, f"{z.zone_id}-P3") - _series(base, f"{z.zone_id}-P3")).loc[during].mean()
    assert d_flow == pytest.approx(0.3 * z.base_flow_m3h, rel=0.15)
    assert d_pres < -0.2


def test_leak_does_not_change_billed_consumption(net):
    zones, sensors = net
    z = zones.iloc[0]
    leak = _leak(z.zone_id, mag=0.3 * z.base_flow_m3h)
    base = simulate(zones, sensors, None, START, 600, faults=NO_FAULTS)
    leaky = simulate(zones, sensors, leak, START, 600, faults=NO_FAULTS)
    diff = _series(leaky, f"{z.zone_id}-SMB").mean() - _series(base, f"{z.zone_id}-SMB").mean()
    assert abs(diff) < 0.05 * z.base_flow_m3h


def test_faults_inject_dirty_data(net):
    zones, sensors = net
    df = simulate(zones, sensors, None, START, 1440, faults=Faults(duplicate_rate=0.01, sentinel_rate=0.01))
    assert df.event_id.duplicated().any()
    assert (df.value == -999.0).any()


def test_known_leaks_respect_detection_time(net):
    zones, _ = net
    sched = build_leak_schedule(zones, START, START + pd.Timedelta(days=60), seed=7)
    as_of = START + pd.Timedelta(days=30)
    known = known_leaks_at(sched, as_of)
    assert (known.detected_at <= as_of).all()
    open_ = known[known.status == "OPEN"]
    assert open_.repaired_at.isna().all()
