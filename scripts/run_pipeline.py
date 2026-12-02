"""Run the local batch end-to-end using Docker Compose (Windows/macOS/Linux)."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "--project-directory", str(ROOT), "--env-file", str(ROOT / ".env")]

EXPORT_SQL = (
    "SELECT order_id, customer_id, city, amount, status, order_date "
    "FROM public.orders ORDER BY order_id"
)


def run(*args: str, stdout=None) -> None:
    subprocess.run([*COMPOSE, *args], cwd=ROOT, check=True, stdout=stdout)


def wait_for_catalog() -> None:
    """Wait for the REST catalog to start accepting requests."""
    for _ in range(45):
        try:
            with urlopen("http://127.0.0.1:8181/v1/config", timeout=2) as response:
                if response.status == 200:
                    return
        except (URLError, TimeoutError, OSError):
            pass
        time.sleep(2)
    raise RuntimeError("Iceberg REST catalog did not become ready; inspect docker compose logs rest")


def extract_batch() -> Path:
    staging = ROOT / "data" / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    target = staging / "orders.csv"
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="wb", prefix=".orders-", suffix=".csv", dir=staging, delete=False) as handle:
            temporary = Path(handle.name)
            run(
                "exec", "-T", "postgres", "sh", "-ec",
                'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" --no-psqlrc --csv --set=ON_ERROR_STOP=1 -c '
                + "'" + EXPORT_SQL + "'",
                stdout=handle,
            )
        if temporary.stat().st_size == 0:
            raise RuntimeError("PostgreSQL export was empty (expected CSV header)")
        os.replace(temporary, target)
        return target
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main() -> int:
    if not (ROOT / ".env").is_file():
        print("Missing .env: copy .env.example to .env before running.", file=sys.stderr)
        return 2

    (ROOT / "data" / "staging").mkdir(parents=True, exist_ok=True)
    (ROOT / "output").mkdir(parents=True, exist_ok=True)
    try:
        print("Starting local Lakehouse services...", flush=True)
        run("up", "-d", "--wait")
        wait_for_catalog()
        csv_path = extract_batch()
        print(f"Extracted PostgreSQL snapshot: {csv_path}", flush=True)
        run(
            "exec", "-T", "spark-iceberg", "spark-submit",
            "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            "--conf", "spark.sql.catalog.demo=org.apache.iceberg.spark.SparkCatalog",
            "--conf", "spark.sql.catalog.demo.type=rest",
            "--conf", "spark.sql.catalog.demo.uri=http://rest:8181",
            "--conf", "spark.sql.catalog.demo.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
            "--conf", "spark.sql.catalog.demo.warehouse=s3://warehouse/",
            "--conf", "spark.sql.catalog.demo.s3.endpoint=http://object-store:9000",
            "--conf", "spark.sql.catalog.demo.s3.path-style-access=true",
            "/home/iceberg/pipeline/build_lakehouse.py",
        )
    except (subprocess.CalledProcessError, RuntimeError, FileNotFoundError) as error:
        print(f"Pipeline failed: {error}", file=sys.stderr)
        return 1

    print("Success. Open http://localhost:8501/dashboard.html", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
