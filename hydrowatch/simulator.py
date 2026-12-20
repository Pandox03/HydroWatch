"""Simulateur de telemetrie hydraulique (1 mesure / capteur / minute).

Le meme code alimente :
  * l'historique batch (fichiers Parquet journaliers type "export SCADA") ;
  * le flux temps reel Kafka (un pas de temps = un tick du producteur).

Modele physique simplifie mais coherent :
  consommation = debit_moyen x profil_journalier x effet_temperature
  debit_entree = consommation + pertes_de_fond + fuites
  pression     = nominale - perte_de_charge(debit_entree^2) - effet_fuite
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class Faults:
    """Imperfections capteurs/reseau injectees pour justifier Silver + Great Expectations."""

    missing_rate: float = 0.004  # mesures perdues
    spike_rate: float = 0.0005  # pics aberrants (x3 a x8)
    sentinel_rate: float = 0.0003  # code erreur capteur (-999)
    duplicate_rate: float = 0.003  # rejeux/doublons de messages
    outage_prob_per_sensor_day: float = 0.08  # panne de communication 30-180 min


NO_FAULTS = Faults(0.0, 0.0, 0.0, 0.0, 0.0)

_PRESSURE_OFFSET = (0.3, 0.0, -0.4)  # entree / milieu / point critique
_PRESSURE_GAIN = (0.6, 1.0, 1.4)  # le point critique est le plus sensible


def _gauss(x: np.ndarray, mu: float, sd: float) -> np.ndarray:
    return np.exp(-0.5 * ((x - mu) / sd) ** 2)


def _raw_profile(hod: np.ndarray, shift: float, weekend: np.ndarray | bool) -> np.ndarray:
    morning = 7.5 + shift + np.where(weekend, 0.8, 0.0)
    prof = (
        0.35
        + 0.75 * np.exp(-0.5 * ((hod - morning) / 1.4) ** 2)
        + 1.00 * _gauss(hod, 19.5 + shift, 1.8)
        + 0.45 * _gauss(hod, 13.0, 2.5)
    )
    return prof * np.where(weekend, 1.05, 1.0)


def daily_profile(hod: np.ndarray, shift: float, weekend: np.ndarray) -> np.ndarray:
    """Profil de demande normalise (moyenne journaliere = 1) : pic matin, pic soir."""
    grid = np.linspace(0, 24, 1440, endpoint=False)
    norm = float(np.mean(_raw_profile(grid, shift, False)))
    return _raw_profile(hod, shift, weekend) / norm


def temperature(t: pd.DatetimeIndex, seed: int) -> np.ndarray:
    """Temperature exterieure : saison + cycle journalier + variation jour a jour (deterministe)."""
    doy = np.asarray(t.dayofyear, dtype=float)
    hod = np.asarray(t.hour, dtype=float) + np.asarray(t.minute, dtype=float) / 60.0
    day_key = (t.floor("D").as_unit("ns").asi8 // 86_400_000_000_000).astype(np.int64)
    offsets = {int(d): np.random.default_rng([seed, int(d) % (2**31)]).normal(0, 2.0) for d in np.unique(day_key)}
    day_off = np.array([offsets[int(d)] for d in day_key])
    return 19.0 + 7.0 * np.sin(2 * np.pi * (doy - 110) / 365.0) + 5.0 * np.sin(2 * np.pi * (hod - 9) / 24.0) + day_off


def leak_flow(zone_id: str, t: pd.DatetimeIndex, leaks: pd.DataFrame | None) -> np.ndarray:
    """Debit de fuite (m3/h) actif a chaque minute pour une zone (verite terrain)."""
    out = np.zeros(len(t))
    if leaks is None or len(leaks) == 0:
        return out
    sub = leaks[leaks["zone_id"] == zone_id]
    if sub.empty:
        return out
    tv = t.as_unit("ns").asi8 // 1_000_000_000
    for r in sub.itertuples():
        s = pd.Timestamp(r.started_at).as_unit("ns").value // 1_000_000_000
        e = pd.Timestamp(r.repaired_at).as_unit("ns").value // 1_000_000_000
        active = (tv >= s) & (tv < e)
        if not active.any():
            continue
        ramp = np.ones(len(t)) if r.abrupt else np.clip((tv - s) / (3 * 3600.0), 0.0, 1.0)
        out += np.where(active, ramp * r.flow_loss_m3h, 0.0)
    return out


def _apply_faults(
    values: np.ndarray, rng: np.random.Generator, f: Faults, n: int, kind: str
) -> np.ndarray:
    v = values.astype(float).copy()
    if f.spike_rate > 0 and kind != "TEMPERATURE":
        m = rng.random(n) < f.spike_rate
        v[m] = v[m] * rng.uniform(3, 8, m.sum())
    if f.sentinel_rate > 0:
        v[rng.random(n) < f.sentinel_rate] = -999.0
    if f.missing_rate > 0:
        v[rng.random(n) < f.missing_rate] = np.nan
    if f.outage_prob_per_sensor_day > 0:
        if rng.random() < f.outage_prob_per_sensor_day * max(n / 1440.0, 1e-3):
            length = int(rng.integers(30, 181))
            start = int(rng.integers(0, max(n - 1, 1)))
            v[start : start + length] = np.nan
    return v


def simulate(
    zones: pd.DataFrame,
    sensors: pd.DataFrame,
    leaks: pd.DataFrame | None,
    start: pd.Timestamp,
    periods: int,
    seed: int = 42,
    faults: Faults = Faults(),
) -> pd.DataFrame:
    """Genere `periods` minutes de mesures pour tous les capteurs (format long, brut).

    Colonnes : event_id, sensor_id, event_ts (ISO-8601 UTC), value, unit.
    Les valeurs NaN (mesures perdues) sont retirees : un capteur muet n'envoie rien.
    """
    start = pd.Timestamp(start).floor("min").as_unit("ns")
    t = pd.date_range(start, periods=periods, freq="1min").as_unit("ns")
    n = len(t)
    rng = np.random.default_rng([seed, int(start.value // 1_000_000_000) % (2**31)])
    hod = np.asarray(t.hour, dtype=float) + np.asarray(t.minute, dtype=float) / 60.0
    weekend = np.asarray(t.dayofweek) >= 5
    temp = temperature(t, seed)
    temp_factor = 1.0 + 0.012 * (temp - 19.0)

    series: dict[str, tuple[np.ndarray, str]] = {}
    for z in zones.itertuples():
        base = z.base_flow_m3h
        prof = daily_profile(hod, z.peak_shift_h, weekend)
        cons = base * prof * temp_factor * (1 + rng.normal(0, 0.03, n))
        billed = cons * 0.97 * (1 + rng.normal(0, 0.01, n))  # sous-comptage + fraude/erreurs
        loss0 = base * z.baseline_loss_frac
        leak = leak_flow(z.zone_id, t, leaks)
        flow_in = np.clip((cons + loss0 + leak) * (1 + rng.normal(0, 0.012, n)) + rng.normal(0, 0.015 * base, n), 0, None)
        ratio = flow_in / base

        series[f"{z.zone_id}-FIN"] = (flow_in, "FLOW_IN")
        series[f"{z.zone_id}-SMB"] = (np.clip(billed, 0, None), "BILLED_FLOW")
        for k in range(3):
            p = (
                z.nominal_pressure_bar
                + _PRESSURE_OFFSET[k]
                - 0.35 * _PRESSURE_GAIN[k] * (ratio**2 - 1.0)
                - 1.4 * _PRESSURE_GAIN[k] * (leak / base)
                + rng.normal(0, 0.04, n)
            )
            series[f"{z.zone_id}-P{k + 1}"] = (np.clip(p, 0.0, None), "PRESSURE")
        if z.has_reservoir:
            lvl = 60 + 25 * np.sin(2 * np.pi * (hod - 3) / 24.0) - 10 * (ratio - 1) + rng.normal(0, 0.5, n)
            series[f"{z.zone_id}-LVL"] = (np.clip(lvl, 5, 98), "LEVEL")
    series["WX-01"] = (temp + rng.normal(0, 0.1, n), "TEMPERATURE")

    units = dict(zip(sensors["sensor_id"], sensors["unit"]))
    ts_iso = np.asarray(t.strftime("%Y-%m-%dT%H:%M:%SZ"), dtype=object)
    epoch = np.asarray((t.asi8 // 1_000_000_000).astype(str), dtype=object)  # t est en ns

    parts = []
    for sid, (vals, kind) in series.items():
        if sid not in units:
            continue
        v = _apply_faults(vals, rng, faults, n, kind)
        keep = ~np.isnan(v)
        if not keep.any():
            continue
        parts.append(
            pd.DataFrame(
                {
                    "event_id": np.char.add(f"{sid}|", epoch[keep].astype(str)),
                    "sensor_id": sid,
                    "event_ts": ts_iso[keep],
                    "value": np.round(v[keep], 3),
                    "unit": units[sid],
                }
            )
        )
    df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(
        columns=["event_id", "sensor_id", "event_ts", "value", "unit"]
    )
    if faults.duplicate_rate > 0 and len(df):
        dup = df.sample(frac=faults.duplicate_rate, random_state=int(rng.integers(0, 2**31)))
        df = pd.concat([df, dup], ignore_index=True)
    return df
