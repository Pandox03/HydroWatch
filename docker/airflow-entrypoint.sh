#!/usr/bin/env bash
# Airflow "tout-en-un" pour le laboratoire : scheduler + webserver, base SQLite, executeur sequentiel.
set -e
airflow db migrate
airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
  --firstname Hydro --lastname Watch --role Admin --email admin@hydrowatch.local || true
airflow scheduler &
exec airflow webserver --port 8080
