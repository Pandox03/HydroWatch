"""DAG Airflow - chaine batch HydroWatch (Lambda + medaillon).

  historique -> Bronze (batch + CDC) -> Silver (staging) -> Great Expectations (GATE)
             -> promotion Silver -> Gold (cube + features) -> ML (fuites || demande, MLflow) -> catalogue

La speed layer (Kafka -> Spark Streaming) tourne en continu dans son propre conteneur ;
ce DAG recalcule le chemin batch et reconcilie les deux vues dans Silver/Gold.
Si Great Expectations echoue, la promotion est bloquee : Silver reste sur la derniere version valide.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

ROOT = "/opt/hydrowatch"
PY = "/opt/jobs-venv/bin/python"

default_args = {
    "owner": "hydrowatch",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}


def job(task_id: str, script: str, **kw) -> BashOperator:
    return BashOperator(task_id=task_id, bash_command=f"cd {ROOT} && {PY} {script}", **kw)


with DAG(
    dag_id="hydrowatch_lambda_medallion",
    description="Batch Bronze -> Silver (GE gate) -> Gold -> ML (MLflow) -> catalogue",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["hydrowatch", "lambda", "delta", "mlflow"],
    doc_md=__doc__,
) as dag:
    ensure_history = BashOperator(
        task_id="ensure_history",
        bash_command=f"cd {ROOT} && (test -d data/batch/sensor_readings || {PY} ingestion/generate_history.py --days 30)",
    )
    bronze_batch = job("bronze_batch", "spark/jobs/01_bronze_batch.py")
    bronze_cdc = job("bronze_cdc", "spark/jobs/02_bronze_cdc.py")
    silver_build = job("silver_build_staging", "spark/jobs/03_silver.py")
    ge_gate = job("great_expectations_gate", "ge/validate_silver.py")
    promote = job("promote_silver", "scripts/promote_silver.py")
    gold = job("gold_cube_and_features", "spark/jobs/04_gold.py")
    train_leak = job("train_leak_detection", "spark/jobs/05_train_leak.py")
    train_demand = job("train_demand_forecast", "spark/jobs/06_train_demand.py")
    catalogue = job("build_metadata_catalogue", "scripts/build_catalogue.py", trigger_rule="all_done")

    ensure_history >> [bronze_batch, bronze_cdc] >> silver_build >> ge_gate >> promote >> gold
    gold >> [train_leak, train_demand] >> catalogue
