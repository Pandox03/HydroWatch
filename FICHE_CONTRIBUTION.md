# Fiche de contribution individuelle

Projet : **HydroWatch** — module *Processus décisionnel Big Data* (EMSI 2026-2027)
Dépôt : https://github.com/Pandox03/HydroWatch

## Répartition des rôles

| Membre | Rôle principal | Périmètre | Fichiers / livrables principaux |
|---|---|---|---|
| **Imad Guidouh** | Ingestion / Kafka | Simulateur de réseau et de capteurs, génération de l'historique, producteur Kafka temps réel, CDC Debezium (MySQL → Kafka), speed layer d'ingestion | `hydrowatch/network.py`, `hydrowatch/simulator.py`, `ingestion/`, `spark/jobs/01_bronze_batch.py`, `02_bronze_cdc.py`, `10_speed_stream.py`, services Kafka/Connect de `docker-compose.yml` |
| **Zakaria Bejgana** | Lakehouse / qualité | Architecture medallion Bronze/Silver/Gold sur Delta Lake, règles de rejet et quarantaine, validation Great Expectations, promotion Silver, cube OLAP | `spark/jobs/03_silver.py`, `04_gold.py`, `ge/validate_silver.py`, `hydrowatch/quality.py`, `hydrowatch/lake.py`, `scripts/promote_silver.py` |
| **Ayoub Zini** | Analytics / ML | Features, modèles de détection de fuites et de prévision de la demande, suivi MLflow, évaluation | `spark/jobs/05_train_leak.py`, `06_train_demand.py`, `hydrowatch/tracking.py`, `data/reports/*_metrics.json` |
| **Tous (partagé)** | Orchestration, dashboards, RGPD | DAG Airflow, dashboards Grafana et Streamlit, gouvernance (dictionnaire de données, registre RGPD, effacement), documentation, tests, rapport et soutenance | `airflow/`, `grafana/`, `dashboard/`, `governance/`, `scripts/`, `docs/`, `tests/` |

## Détail par membre (à rédiger par chacun, 5-10 lignes)

**Imad Guidouh** — …

**Zakaria Bejgana** — …

**Ayoub Zini** — …

## Compétences du module démontrées

Ingestion batch/streaming (Kafka, CDC) · Spark / Spark Streaming · Delta Lake & medallion · Qualité (Great Expectations) ·
Orchestration (Airflow) · ML (Spark MLlib, MLflow) · Visualisation (Grafana, Streamlit) · Gouvernance, RGPD, sécurité · Docker.
