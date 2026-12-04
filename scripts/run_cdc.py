"""Bootstrap and manage the optional local Debezium + Kafka + Spark CDC stack.

Requires Docker Compose v2 and the same .env file used in Phase 1.
No third-party Python packages are needed on the host.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
COMPOSE = [
    "docker", "compose", "--project-directory", str(ROOT),
    "--env-file", str(ROOT / ".env"),
    "-f", str(ROOT / "docker-compose.yml"),
    "-f", str(ROOT / "docker-compose.cdc.yml"),
    "--profile", "cdc",
]
CONNECT_URL = "http://127.0.0.1:8083"
CONNECTOR = "orders-postgres-cdc"


def docker(*args: str) -> None:
    subprocess.run([*COMPOSE, *args], cwd=ROOT, check=True)


def load_local_env() -> dict[str, str]:
    location = ROOT / ".env"
    if not location.exists():
        raise FileNotFoundError("Missing .env; copy .env.example to .env")
    values: dict[str, str] = {}
    for raw in location.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        if not sep:
            raise ValueError("Malformed .env line")
        values[key.strip()] = value.strip().strip("'\"")
    required = ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB")
    if any(not values.get(key) for key in required):
        raise ValueError("Database credentials are missing from .env")
    return values


def get_json(path: str) -> dict:
    with urlopen(f"{CONNECT_URL}{path}", timeout=5) as response:
        return json.load(response)


def wait_for_connect() -> None:
    for _ in range(60):
        try:
            get_json("/connectors")
            return
        except (URLError, TimeoutError, ValueError, OSError):
            time.sleep(2)
    raise RuntimeError("Kafka Connect not ready; run docker compose logs connect")


def connector_config(env: dict[str, str]) -> dict[str, str]:
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": env["POSTGRES_USER"],
        "database.password": env["POSTGRES_PASSWORD"],
        "database.dbname": env["POSTGRES_DB"],
        "topic.prefix": "lakehouse",
        "schema.include.list": "public",
        "table.include.list": "public.orders",
        "plugin.name": "pgoutput",
        "slot.name": "lakehouse_orders_slot",
        "publication.name": "lakehouse_orders_pub",
        "publication.autocreate.mode": "filtered",
        "snapshot.mode": "initial",
        "decimal.handling.mode": "string",
        "tombstones.on.delete": "false",
        "include.schema.changes": "false",
    }


def ensure_connector(env: dict[str, str]) -> None:
    try:
        get_json(f"/connectors/{CONNECTOR}")
        print("Debezium connector already exists; keeping its offset/config.", flush=True)
        return
    except HTTPError as error:
        if error.code != 404:
            raise
    body = json.dumps({"name": CONNECTOR, "config": connector_config(env)}).encode("utf-8")
    request = Request(
        f"{CONNECT_URL}/connectors",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(request, timeout=20) as response:
        if response.status not in (200, 201):
            raise RuntimeError(f"Connector creation returned HTTP {response.status}")
    print("Debezium connector created.", flush=True)


def wait_for_connector_task() -> None:
    for _ in range(60):
        try:
            state = get_json(f"/connectors/{CONNECTOR}/status")
            tasks = state.get("tasks", [])
            if state.get("connector", {}).get("state") == "FAILED" or any(
                task.get("state") == "FAILED" for task in tasks
            ):
                raise RuntimeError(f"Debezium connector/task failed: {state}")
            if state.get("connector", {}).get("state") == "RUNNING" and tasks and all(
                task.get("state") == "RUNNING" for task in tasks
            ):
                return
        except HTTPError as error:
            if error.code != 404:
                raise
        time.sleep(2)
    raise RuntimeError("Debezium connector task not RUNNING; inspect Connect logs")


def start() -> None:
    env = load_local_env()
    (ROOT / "output").mkdir(parents=True, exist_ok=True)
    (ROOT / "data" / "checkpoints").mkdir(parents=True, exist_ok=True)
    print("Starting PostgreSQL (logical WAL), Kafka, Connect, S3 and Iceberg...", flush=True)
    docker(
        "up", "-d", "--wait",
        "postgres", "object-store", "create-bucket", "rest", "kafka", "connect", "dashboard",
    )
    wait_for_connect()
    docker(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:9092",
        "--create", "--if-not-exists",
        "--topic", "lakehouse.public.orders",
        "--partitions", "1",
        "--replication-factor", "1",
    )
    ensure_connector(env)
    wait_for_connector_task()
    docker("up", "-d", "spark-cdc")
    print("CDC stack started. Follow logs: docker compose -f docker-compose.yml "
          "-f docker-compose.cdc.yml --profile cdc logs -f spark-cdc", flush=True)
    print("Dashboard: http://localhost:8501/dashboard.html", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Manage local Phase 2 CDC stack")
    parser.add_argument("command", nargs="?", choices=("start", "status", "stop"), default="start")
    command = parser.parse_args().command
    try:
        if command == "start":
            start()
        elif command == "status":
            docker("ps")
            try:
                status = get_json(f"/connectors/{CONNECTOR}/status")
                print(json.dumps(status, indent=2))
            except (URLError, HTTPError):
                print("Connector status unavailable.", file=sys.stderr)
        else:
            docker("stop", "spark-cdc", "connect", "kafka")
    except (OSError, ValueError, RuntimeError, HTTPError, URLError, subprocess.CalledProcessError) as error:
        # Avoid printing HTTP connector request details (including credentials).
        if isinstance(error, HTTPError):
            print(f"Phase 2 failed: HTTP {error.code} from Kafka Connect", file=sys.stderr)
        else:
            print(f"Phase 2 failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
