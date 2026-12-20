"""Regles metier de validite d'une mesure, partagees par le batch (Silver) et le streaming.

Une seule definition => pas de duplication de logique entre les chemins batch et speed
(le risque principal de l'architecture Lambda).
"""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

# Bornes physiques / metier par type de capteur.
FLOW_MAX_FACTOR = 3.2  # debit max plausible = 3.2 x debit moyen de la zone (pic + fuite)
PRESSURE_MAX_MARGIN_BAR = 1.5  # pression max plausible = nominale + 1.5 bar
LEVEL_RANGE = (0.0, 100.0)
TEMP_RANGE = (-15.0, 50.0)


def reject_reason(
    sensor_type: Column,
    value: Column,
    base_flow_m3h: Column,
    nominal_pressure_bar: Column,
) -> Column:
    """Retourne NULL si la mesure est valide, sinon le code de rejet (-> quarantaine)."""
    flow_max = F.coalesce(base_flow_m3h, F.lit(1e9)) * F.lit(FLOW_MAX_FACTOR)
    pressure_max = F.coalesce(nominal_pressure_bar, F.lit(1e9)) + F.lit(PRESSURE_MAX_MARGIN_BAR)
    return (
        F.when(value.isNull(), F.lit("NULL_VALUE"))
        .when(value == F.lit(-999.0), F.lit("SENSOR_ERROR_CODE"))
        .when(sensor_type.isin("FLOW_IN", "BILLED_FLOW") & ((value < 0) | (value > flow_max)), F.lit("FLOW_OUT_OF_RANGE"))
        .when(sensor_type == "PRESSURE", F.when((value < 0) | (value > pressure_max), F.lit("PRESSURE_OUT_OF_RANGE")))
        .when(
            (sensor_type == "LEVEL") & ((value < LEVEL_RANGE[0]) | (value > LEVEL_RANGE[1])),
            F.lit("LEVEL_OUT_OF_RANGE"),
        )
        .when(
            (sensor_type == "TEMPERATURE") & ((value < TEMP_RANGE[0]) | (value > TEMP_RANGE[1])),
            F.lit("TEMP_OUT_OF_RANGE"),
        )
    )
