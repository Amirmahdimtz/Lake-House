"""Local monitoring and alerting for the optional Phase 2 streaming Lakehouse.

Checks Spark container state, Debezium connector/tasks and the published Gold CSV.
Run once or continuously in a separate terminal. This is an MVP observability
layer, not a production monitoring service or a measurement of CDC source lag.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlparse
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "output"
CONNECT_STATUS_URL = "http://127.0.0.1:8083/connectors/orders-postgres-cdc/status"
COMPOSE = [
    "docker", "compose", "--project-directory", str(ROOT),
    "--env-file", str(ROOT / ".env"),
    "-f", str(ROOT / "docker-compose.yml"),
    "-f", str(ROOT / "docker-compose.cdc.yml"),
    "--profile", "cdc",
]
REQUIRED_COLUMNS = {"order_date", "city", "order_count", "total_amount"}


def connector_check(url: str = CONNECT_STATUS_URL) -> dict:
    try:
        with urlopen(url, timeout=4) as response:
            status = json.load(response)
        tasks = status.get("tasks", [])
        healthy = (
            status.get("connector", {}).get("state") == "RUNNING"
            and bool(tasks)
            and all(task.get("state") == "RUNNING" for task in tasks)
        )
        return {
            "ok": healthy,
            "detail": "Connector and all tasks RUNNING" if healthy else "Connector or task not RUNNING",
        }
    except (OSError, ValueError, TypeError) as error:
        return {"ok": False, "detail": f"Connect status unavailable: {type(error).__name__}"}


def spark_check() -> dict:
    try:
        command = [*COMPOSE, "ps", "--status", "running", "--services", "spark-cdc"]
        result = subprocess.run(
            command, cwd=ROOT, capture_output=True, text=True, timeout=15, check=True
        )
        running = "spark-cdc" in result.stdout.splitlines()
        return {"ok": running, "detail": "spark-cdc running" if running else "spark-cdc not running"}
    except (OSError, subprocess.SubprocessError) as error:
        return {"ok": False, "detail": f"Cannot inspect Spark service: {type(error).__name__}"}


def report_check(path: Path, now: float, max_report_age_seconds: int | None) -> dict:
    if not path.is_file():
        return {"ok": False, "detail": "Gold report not published yet"}

    try:
        age = max(0, round(now - path.stat().st_mtime, 1))
        count = 0
        total = Decimal("0")
        with path.open(newline="", encoding="utf-8") as file:
            reader = csv.DictReader(file)
            if not reader.fieldnames or not REQUIRED_COLUMNS.issubset(reader.fieldnames):
                raise ValueError("Missing report columns")
            for row in reader:
                amount = Decimal(row["total_amount"])
                orders = int(row["order_count"])
                if not amount.is_finite() or amount < 0 or orders < 0:
                    raise ValueError("Invalid report value")
                total += amount
                count += orders
        if max_report_age_seconds is not None and age > max_report_age_seconds:
            return {
                "ok": False, "detail": "Gold report publication age exceeded threshold",
                "age_seconds": age, "order_count": count, "total_amount": str(total),
            }
        return {
            "ok": True, "detail": "Gold report readable",
            "age_seconds": age, "order_count": count, "total_amount": str(total),
        }
    except (OSError, ValueError, TypeError, InvalidOperation, KeyError) as error:
        return {"ok": False, "detail": f"Gold report cannot be parsed: {type(error).__name__}"}


def check_all(now: float, max_report_age_seconds: int | None) -> dict:
    checks = {
        "debezium": connector_check(),
        "spark": spark_check(),
        "gold_report": report_check(OUTPUT / "daily_sales.csv", now, max_report_age_seconds),
    }
    is_healthy = all(item["ok"] for item in checks.values())
    return {
        "observed_at": datetime.fromtimestamp(now, tz=timezone.utc).isoformat(),
        "status": "healthy" if is_healthy else "unhealthy",
        "checks": checks,
    }


def atomic_json(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False,
            prefix=".monitor-", suffix=".json",
        ) as out:
            temporary = Path(out.name)
            json.dump(obj, out, ensure_ascii=False, indent=2)
            out.write("\n")
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def previous_status(path: Path) -> str | None:
    try:
        with path.open(encoding="utf-8") as file:
            previous = json.load(file)
        return previous.get("status")
    except (OSError, ValueError, AttributeError):
        return None


def write_alert(path: Path, status: dict, previous: str | None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    message = {
        "time": status["observed_at"],
        "event": "recovered" if status["status"] == "healthy" else "unhealthy",
        "previous": previous,
        "failed_checks": [
            key for key, check in status["checks"].items() if not check["ok"]
        ],
    }
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(message, ensure_ascii=False) + "\n")
    print(f"ALERT {message['event']}: {', '.join(message['failed_checks']) or 'checks recovered'}",
          file=sys.stderr, flush=True)

    webhook = os.environ.get("LAKEHOUSE_ALERT_WEBHOOK_URL", "")
    if webhook:
        parts = urlparse(webhook)
        # Never allow plain HTTP or log the URL (it may contain a token).
        if parts.scheme != "https" or not parts.hostname or parts.username or parts.password:
            print("Webhook alert not sent: expected HTTPS URL without userinfo", file=sys.stderr)
            return
        try:
            request = Request(
                webhook, data=json.dumps(message).encode("utf-8"),
                headers={"Content-Type": "application/json"}, method="POST",
            )
            with urlopen(request, timeout=5) as response:
                if not 200 <= response.status < 300:
                    raise OSError("Unsuccessful webhook response")
        except OSError:
            print("Webhook alert delivery failed (local alert retained)", file=sys.stderr)


def run_once(max_report_age_seconds: int | None, now: float | None = None) -> dict:
    when = time.time() if now is None else now
    status_path = OUTPUT / "monitoring" / "status.json"
    old = previous_status(status_path)
    current = check_all(when, max_report_age_seconds)
    atomic_json(status_path, current)

    # De-duplicate alerts: write one initial failure/recovery and later transitions.
    if old != current["status"]:
        write_alert(OUTPUT / "monitoring" / "alerts.jsonl", current, old)
    print(json.dumps(current, ensure_ascii=False, indent=2), flush=True)
    return current


def main() -> int:
    parser = argparse.ArgumentParser(description="Check local Lakehouse CDC health")
    parser.add_argument("--watch", action="store_true", help="Repeat checks until interrupted")
    parser.add_argument("--interval-seconds", type=int, default=30)
    parser.add_argument(
        "--max-report-age-seconds", type=int, default=None,
        help="Optional age threshold for the Gold report; idle streams may be healthy",
    )
    args = parser.parse_args()
    if args.interval_seconds < 5 or (
        args.max_report_age_seconds is not None and args.max_report_age_seconds < 1
    ):
        parser.error("interval must be >=5s; report-age threshold must be positive")

    try:
        while True:
            status = run_once(args.max_report_age_seconds)
            if not args.watch:
                return 0 if status["status"] == "healthy" else 1
            time.sleep(args.interval_seconds)
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
