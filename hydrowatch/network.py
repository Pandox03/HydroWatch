"""Modele du reseau : zones de distribution (DMA), capteurs, planning des fuites.

Les donnees sont *synthetiques mais physiquement coherentes* : un jeu realiste est
genere a partir d'un modele simple (demande journaliere, pertes de fond, fuites,
chute de pression) pour fournir un volume Big Data et une verite terrain pour le ML.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

DISTRICTS = {
    "Anfa": (33.5950, -7.6500),
    "Maarif": (33.5731, -7.6300),
    "Ain Sebaa": (33.6100, -7.5300),
    "Hay Hassani": (33.5500, -7.6700),
    "Sidi Maarouf": (33.5300, -7.6400),
}

# Noms/adresses entierement fictifs (donnees personnelles synthetiques, cf. RGPD).
FIRST_NAMES = ["Youssef", "Hamza", "Soufiane", "Reda", "Anas", "Mehdi", "Karim", "Omar", "Adil", "Walid"]
LAST_NAMES = ["Alaoui", "Bennani", "Chraibi", "Daoudi", "El Fassi", "Gharbi", "Idrissi", "Lahlou", "Mansouri", "Tazi"]
STREETS = ["Rue des Orangers", "Avenue des FAR", "Boulevard Zerktouni", "Rue Ibn Sina", "Rue Al Massira", "Avenue Hassan II"]

SENSOR_TYPES = {
    "FLOW_IN": "m3/h",
    "BILLED_FLOW": "m3/h",
    "PRESSURE": "bar",
    "LEVEL": "pct",
    "TEMPERATURE": "degC",
}


def build_zones(n_zones: int = 20, seed: int = 42) -> pd.DataFrame:
    """Referentiel des zones (DMA) : taille, age du reseau, pression nominale..."""
    rng = np.random.default_rng(seed)
    districts = list(DISTRICTS)
    rows = []
    for i in range(n_zones):
        district = districts[i % len(districts)]
        lat0, lon0 = DISTRICTS[district]
        n_conn = int(rng.integers(800, 6000))
        # 4.5 hab/branchement, ~110 L/hab/jour -> debit moyen en m3/h
        base_m3h = n_conn * 4.5 * 0.110 / 24.0
        age = float(rng.uniform(8, 55))
        # les reseaux anciens perdent plus (pertes de fond)
        loss_frac = float(np.clip(0.06 + age / 55.0 * 0.12 + rng.normal(0, 0.01), 0.05, 0.22))
        rows.append(
            {
                "zone_id": f"Z{i + 1:02d}",
                "zone_name": f"{district} - Secteur {i // len(districts) + 1}",
                "district": district,
                "latitude": round(lat0 + float(rng.normal(0, 0.012)), 5),
                "longitude": round(lon0 + float(rng.normal(0, 0.012)), 5),
                "n_connections": n_conn,
                "pipe_length_km": round(n_conn * 0.012 * float(rng.uniform(0.8, 1.3)), 2),
                "avg_pipe_age_years": round(age, 1),
                "has_reservoir": bool(rng.random() < 0.4),
                "nominal_pressure_bar": round(float(rng.uniform(3.2, 5.0)), 2),
                "base_flow_m3h": round(base_m3h, 2),
                "baseline_loss_frac": round(loss_frac, 4),
                "peak_shift_h": round(float(rng.uniform(-0.6, 0.6)), 2),
            }
        )
    return pd.DataFrame(rows)


def build_sensors(zones: pd.DataFrame) -> pd.DataFrame:
    """Un compteur d'entree, un agregat de compteurs abonnes, 3 pressions, 1 niveau (si reservoir)."""
    rows = []
    for z in zones.itertuples():
        zid = z.zone_id
        rows.append((f"{zid}-FIN", zid, "FLOW_IN", "m3/h", "Compteur d'entree de zone"))
        rows.append((f"{zid}-SMB", zid, "BILLED_FLOW", "m3/h", "Agregat compteurs intelligents"))
        for k, loc in enumerate(["entree", "milieu", "point critique"], start=1):
            rows.append((f"{zid}-P{k}", zid, "PRESSURE", "bar", f"Pression {loc}"))
        if z.has_reservoir:
            rows.append((f"{zid}-LVL", zid, "LEVEL", "pct", "Niveau du reservoir"))
    rows.append(("WX-01", "NET", "TEMPERATURE", "degC", "Station meteo reseau"))
    return pd.DataFrame(rows, columns=["sensor_id", "zone_id", "sensor_type", "unit", "location"])


def build_leak_schedule(
    zones: pd.DataFrame,
    start: pd.Timestamp,
    end: pd.Timestamp,
    seed: int = 42,
    mean_days_between_leaks: float = 18.0,
) -> pd.DataFrame:
    """Planning complet (verite terrain) des fuites : debut, detection, reparation, debit perdu."""
    rng = np.random.default_rng(seed + 1)
    span_days = (end - start).total_seconds() / 86400.0
    rows = []
    leak_no = 1
    for z in zones.itertuples():
        # Poisson : plus de fuites sur les reseaux anciens
        rate = (1.0 / mean_days_between_leaks) * (0.6 + z.avg_pipe_age_years / 55.0)
        n = int(rng.poisson(rate * span_days))
        for _ in range(n):
            s = start + pd.Timedelta(seconds=float(rng.uniform(0, span_days * 86400.0)))
            duration_h = float(np.clip(rng.lognormal(np.log(30.0), 0.8), 4.0, 240.0))
            # fraction du debit moyen perdue : de petites fuites (difficiles) aux ruptures
            frac = float(np.clip(rng.lognormal(np.log(0.12), 0.55), 0.04, 0.45))
            mag = round(frac * z.base_flow_m3h, 2)
            detect_after_h = duration_h * float(rng.uniform(0.35, 0.9))
            rows.append(
                {
                    "leak_id": f"L{leak_no:05d}",
                    "zone_id": z.zone_id,
                    "pipe_id": f"{z.zone_id}-PIPE-{int(rng.integers(1, 40)):03d}",
                    "started_at": s.floor("s"),
                    "detected_at": (s + pd.Timedelta(hours=detect_after_h)).floor("s"),
                    "repaired_at": (s + pd.Timedelta(hours=duration_h)).floor("s"),
                    "flow_loss_m3h": mag,
                    "abrupt": bool(rng.random() < 0.3),
                    "severity": "HIGH" if frac > 0.25 else ("MEDIUM" if frac > 0.10 else "LOW"),
                    "technician_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
                    "intervention_address": f"{int(rng.integers(1, 200))} {rng.choice(STREETS)}, {z.district}",
                }
            )
            leak_no += 1
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    return df.sort_values("started_at").reset_index(drop=True)


def known_leaks_at(schedule: pd.DataFrame, as_of: pd.Timestamp) -> pd.DataFrame:
    """Etat de `leak_events` tel que connu des operateurs a l'instant `as_of`.

    Une fuite n'est enregistree qu'a sa detection ; elle reste OPEN tant qu'elle n'est pas reparee.
    """
    if schedule.empty:
        return schedule.copy()
    known = schedule[schedule["detected_at"] <= as_of].copy()
    known["status"] = np.where(known["repaired_at"] <= as_of, "REPAIRED", "OPEN")
    known.loc[known["status"] == "OPEN", "repaired_at"] = pd.NaT
    return known
