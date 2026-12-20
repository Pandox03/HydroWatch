"""Configuration centrale (chemins, topics, connexions) lue depuis l'environnement."""
from __future__ import annotations

import os
from pathlib import Path

# Racine du projet : /opt/hydrowatch dans Docker, dossier du depot en local.
ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[1]))
DATA = Path(os.environ.get("DATA_DIR", ROOT / "data"))

# Donnees sources
BATCH_DIR = DATA / "batch"
REFERENCE_DIR = DATA / "reference"

# Lakehouse (medaillon)
LAKE = DATA / "lakehouse"
BRONZE = LAKE / "bronze"
SILVER = LAKE / "silver"
SILVER_STAGING = LAKE / "silver_staging"
GOLD = LAKE / "gold"
CHECKPOINTS = LAKE / "_checkpoints"
MODELS = DATA / "models"
REPORTS = DATA / "reports"

# Kafka
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_SENSORS = os.environ.get("TOPIC_SENSORS", "hydro.sensors.raw")
TOPIC_CDC_LEAKS = os.environ.get("TOPIC_CDC_LEAKS", "hydro.hydro.leak_events")

# MySQL (referentiel, interventions, sortie speed layer pour Grafana)
MYSQL_HOST = os.environ.get("MYSQL_HOST", "mysql")
MYSQL_PORT = int(os.environ.get("MYSQL_PORT", "3306"))
MYSQL_DB = os.environ.get("MYSQL_DB", "hydro")
MYSQL_USER = os.environ.get("MYSQL_APP_USER", "hydro_app")
MYSQL_PASSWORD = os.environ.get("MYSQL_APP_PASSWORD", "hydro_app_pw")

# MLflow
MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")

# RGPD : sel de pseudonymisation (a surcharger via .env)
PSEUDO_SALT = os.environ.get("PSEUDO_SALT", "hydrowatch-dev-salt")

# Horizon de maturite des etiquettes ML : les fuites des derniers jours ne sont pas
# encore toutes declarees, on n'utilise donc pas ces heures pour entrainer/evaluer.
LABEL_MATURITY_HOURS = int(os.environ.get("LABEL_MATURITY_HOURS", "72"))


def ensure_dirs() -> None:
    for p in (BATCH_DIR, REFERENCE_DIR, BRONZE, SILVER, GOLD, CHECKPOINTS, MODELS, REPORTS):
        p.mkdir(parents=True, exist_ok=True)
