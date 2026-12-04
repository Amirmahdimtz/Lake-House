# Lake-House — Phase 1: Batch Lakehouse MVP

A local, reproducible Lakehouse demo: **PostgreSQL → Batch extract → Spark → Apache Iceberg tables on S3-compatible storage → Sales dashboard**.

این مخزن فاز اول یک پروژه آموزشی عملی Lakehouse است. هدف آن اجرای یک مسیر واقعی داده، از دیتابیس عملیاتی تا گزارش فروش، روی سیستم شخصی است؛ بدون نیاز به حساب AWS.

## Architecture

```mermaid
flowchart TD
    PG[(PostgreSQL / orders)] -->|scheduled or manual snapshot| EX[Batch export: psql CSV]
    EX --> ST[(Local staging CSV)]
    ST --> SP[Apache Spark]
    SP --> BR[(Iceberg Bronze / raw)]
    BR --> SI[(Iceberg Silver / validated)]
    SI --> GO[(Iceberg Gold / daily sales)]
    GO --> DA[Static HTML Sales Dashboard]
    CAT[Iceberg REST Catalog] -.-> BR
    CAT -.-> SI
    CAT -.-> GO
    S3[(S3-compatible RustFS)] --- CAT
```

All Iceberg table data/metadata are stored on local **S3-compatible RustFS** via the Apache Iceberg REST demo catalog. Spark performs transformations. The dashboard is a simple static BI output; a full BI server is intentionally out of scope for phase 1.

## Prerequisites

- Docker Desktop with Docker Compose v2 (Linux, macOS or Windows)
- Python 3.10+ on your machine, for the cross-platform runner
- Internet access for the initial container image downloads

## Run the MVP

1. Copy the demo environment file and review the **local-only** credentials:
   - Linux/macOS: `cp .env.example .env`
   - Windows PowerShell: `Copy-Item .env.example .env`
2. Run `python scripts/run_pipeline.py`.
3. Open **http://localhost:8501/dashboard.html**.
4. For a table-level check: `docker compose exec spark-iceberg spark-sql -e "SELECT * FROM demo.gold.daily_sales ORDER BY order_date, city"`.

The runner starts services, waits for the Iceberg catalog, exports the PostgreSQL snapshot to `data/staging/orders.csv`, loads Bronze/Silver/Gold Iceberg tables with Spark, and publishes `output/daily_sales.csv` plus `output/dashboard.html`.

### Try a second batch

Modify an order (example assumes the demo database credentials in `.env.example`):

```sh
docker compose exec postgres psql -U lakehouse -d lakehouse -c "UPDATE public.orders SET amount = 250.00 WHERE order_id = 101;"
python scripts/run_pipeline.py
```

The same orders are not duplicated by subsequent runs: each batch **atomically replaces each unpartitioned Iceberg table's active data snapshot**. This demo uses full snapshots, not CDC.

### Tests and cleanup

- Unit tests (no Docker needed): `python -m unittest discover -s tests -v`
- Stop services: `docker compose down` (database and object-store volumes remain, but the **demo REST fixture catalog is not guaranteed to preserve table registrations** across recreation; rerun the pipeline after restarting).
- **Destructive** reset (deletes local PostgreSQL and S3 data): `docker compose down -v`

## Files

| Path | Purpose |
| --- | --- |
| `docker-compose.yml` | PostgreSQL, RustFS object storage, bucket initializer, Iceberg REST catalog, Spark, dashboard |
| `sql/001_init.sql` | Example orders table and initial data |
| `scripts/run_pipeline.py` | Cross-platform batch runner |
| `pipeline/build_lakehouse.py` | Spark Bronze → Silver → Gold pipeline |
| `pipeline/reporting.py` | HTML dashboard and CSV export |
| `tests/test_reporting.py` | Tests for pure Python reporting logic |
| `.env.example` | Local-only demo configuration (copy to ignored `.env`) |

## Understanding the layers

- **Bronze:** source rows as text, plus ingestion timestamp.
- **Silver:** typed and validated orders; invalid records are excluded from Silver and remain in Bronze for investigation.
- **Gold:** paid order totals grouped by date and city; this is the source of the dashboard.

## Important boundaries

**Learning / local development only.** `apache/iceberg-rest-fixture` is a test fixture, **not** a production catalog. RustFS uses demo credentials and loopback-bound ports. Full Docker integration has not been run in this chat; the repository includes Python unit tests and static configuration checks.

This first phase does **not** include CDC, Kafka, Airflow, automatic scheduling, production authentication, authorization, backups, or incremental processing. Those are later phases. The batch uses a temporary local CSV handoff; actual Iceberg tables live in S3-compatible storage.

Do not put real customer data or real credentials in this environment.

## Phase 2 — CDC + Kafka + Structured Streaming

Phase 2 adds an optional local streaming path without removing the Batch MVP.

**Quick start:** `python scripts/run_cdc.py start` (after copying `.env.example` to `.env`). The source is Debezium PostgreSQL logical replication, Kafka buffers changes, and Spark micro-batches use Iceberg `MERGE` for current-state orders.

**Read the [Phase 2 walkthrough, test cases and caveats](docs/phase2-cdc.md) before starting.** Do not run Phase 1 batch writes concurrently with the streaming consumer. Docker End-to-End has not yet been verified.


## Phase 3 (step 1): Monitoring and Alerting

A local health monitor checks the Debezium connector, running Spark consumer and the published Gold report. It stores a machine-readable status JSON and transition alerts in ignored \`output/monitoring/\` files.

\`\`\`sh
python scripts/monitor_pipeline.py
python scripts/monitor_pipeline.py --watch --interval-seconds 30
\`\`\`

See [Phase 3 monitoring documentation](docs/phase3-monitoring.md) for limitations, thresholds, and optional HTTPS alert webhook. This phase is being developed on top of the Phase 2 branch and **is not production ready**.
