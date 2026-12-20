"""Enregistre le connecteur Debezium MySQL (CDC de la table hydro.leak_events -> Kafka).

Les changements INSERT/UPDATE/DELETE sont publies dans le topic `hydro.hydro.leak_events`
(enveloppe Debezium : before / after / op / ts_ms). Idempotent : met a jour la config si elle existe.

  docker compose --profile cdc up -d connect
  docker compose run --rm jobs python ingestion/register_connector.py
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

CONNECT_URL = os.environ.get("CONNECT_URL", "http://connect:8083")
NAME = "hydro-mysql-leaks"

CONFIG = {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "tasks.max": "1",
    "database.hostname": os.environ.get("MYSQL_HOST", "mysql"),
    "database.port": "3306",
    "database.user": "debezium",
    "database.password": os.environ.get("DEBEZIUM_PASSWORD", "debezium_pw"),
    "database.server.id": "5400",
    "topic.prefix": "hydro",
    "database.include.list": "hydro",
    "table.include.list": "hydro.leak_events",
    "schema.history.internal.kafka.bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
    "schema.history.internal.kafka.topic": "schema-history.hydro",
    "include.schema.changes": "false",
    "snapshot.mode": "initial",
    "decimal.handling.mode": "double",      # flow_loss_m3h en nombre JSON
    "time.precision.mode": "connect",       # DATETIME -> epoch en millisecondes
    "tombstones.on.delete": "false",
}


def call(method: str, path: str, body: dict | None = None) -> tuple[int, str]:
    req = urllib.request.Request(
        CONNECT_URL + path,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:  # Connect pas encore pret
        return 0, str(e)


def main() -> None:
    for _ in range(40):
        code, _ = call("GET", "/connectors")
        if code == 200:
            break
        print("En attente de Kafka Connect...", flush=True)
        time.sleep(4)
    else:
        sys.exit("Kafka Connect injoignable : docker compose --profile cdc up -d connect")

    code, out = call("PUT", f"/connectors/{NAME}/config", CONFIG)
    print(f"PUT /connectors/{NAME}/config -> {code}")
    if code not in (200, 201):
        sys.exit(out)
    time.sleep(5)
    _, status = call("GET", f"/connectors/{NAME}/status")
    print(json.dumps(json.loads(status), indent=2))


if __name__ == "__main__":
    main()
