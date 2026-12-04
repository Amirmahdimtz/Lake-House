# Phase 2 — CDC + Kafka + streaming Iceberg

This optional phase adds **PostgreSQL logical replication → Debezium → Kafka → Spark Structured Streaming (micro-batches) → Iceberg Bronze/Silver → Gold → HTML dashboard**.

The original Phase 1 `python scripts/run_pipeline.py` remains available. **Do not run the full-snapshot Phase 1 pipeline while the Phase 2 streaming consumer owns Silver/Gold:** both write the same tables, so running both at once may overwrite state.

## Architecture

```mermaid
flowchart TD
    PG[(PostgreSQL orders / WAL)] --> DBZ[Debezium PostgreSQL Connector]
    DBZ --> KF[(Kafka: lakehouse.public.orders)]
    KF --> ST[Spark Structured Streaming / foreachBatch]
    ST --> BR[(Iceberg Bronze: order_changes)]
    ST --> SI[(Iceberg Silver: current orders)]
    SI --> GO[(Iceberg Gold: daily_sales)]
    GO --> UI[Static HTML dashboard]
    CP[(Persistent checkpoint)] -.-> ST
    CAT[(Iceberg REST demo catalog)] -.-> BR
    CAT -.-> SI
    CAT -.-> GO
```

- **CDC:** Debezium reads an initial snapshot and then WAL updates, inserts and deletes.
- **Transport:** a **single-partition** Kafka topic preserves total event order for this local demo.
- **Spark:** processes up to 500 Kafka messages per micro-batch, usually every 10 seconds, and records progress in a local checkpoint.
- **Bronze:** raw JSON CDC messages with their topic/partition/offset (MERGE avoids duplicate event rows on replay).
- **Silver:** latest current orders via Iceberg `MERGE INTO` including deletes; the last Kafka offset per order wins in a batch.
- **Gold:** recomputed from Silver after each successful micro-batch. This is intentionally simple; it is **not** optimized for large tables.
- **Dashboard:** regenerated after Gold is saved and its totals are validated. Static HTML is refreshed by reloading your browser.

## Start

Requires Docker Desktop with Compose v2, Python 3.10+ and a copied `.env` from Phase 1.

```powershell
Copy-Item .env.example .env
python scripts/run_cdc.py start
```

The runner starts local services, creates the Kafka topic, registers the Debezium connector using credentials from `.env`, waits for the task to be RUNNING, then starts the Spark CDC container.

**First use:** the connector takes an initial snapshot, so the existing 6 demo orders should appear in Silver and 4 paid orders should produce a total of **730.50**. Initial processing may take additional time while images and Spark Kafka dependencies download.

```sh
python scripts/run_cdc.py status
docker compose -f docker-compose.yml -f docker-compose.cdc.yml --profile cdc logs -f spark-cdc
```

Open **http://localhost:8501/dashboard.html** once the first micro-batch completes.

## Verify INSERT, UPDATE and DELETE

These commands target the *demo* database and are examples, not migrations:

```sh
docker compose -f docker-compose.yml -f docker-compose.cdc.yml --profile cdc exec postgres psql -U lakehouse -d lakehouse -c "INSERT INTO public.orders (order_id, customer_id, city, amount, status, order_date) VALUES (107, 7, 'Tehran', 50.00, 'paid', CURRENT_DATE);"

docker compose -f docker-compose.yml -f docker-compose.cdc.yml --profile cdc exec postgres psql -U lakehouse -d lakehouse -c "UPDATE public.orders SET amount = 250.00 WHERE order_id = 101;"

docker compose -f docker-compose.yml -f docker-compose.cdc.yml --profile cdc exec postgres psql -U lakehouse -d lakehouse -c "DELETE FROM public.orders WHERE order_id = 105;"
```

From the seeded initial total 730.50, the three changes above result in **800.50** (plus 50 +130 -110). Reload the dashboard after a successful Spark micro-batch.

## Restart/stop

```sh
python scripts/run_cdc.py stop
python scripts/run_cdc.py start
```

The local Kafka volume and Spark checkpoint are kept. **Do not delete the Kafka volume or Spark checkpoints independently**. Retention gaps or losing the demonstration REST catalog's registration state can invalidate existing checkpoints. This code fails on Kafka data loss rather than quietly skipping missing events.

**Do not run `docker compose down -v` unless you intend to delete local data.** The REST fixture is a test-only catalog; its registrations may not persist across container recreation. Production requires a durable catalog, verified recovery procedures, secure Kafka/Connect configuration, and end-to-end integration testing.

## Implementation and limits

- Added `docker-compose.cdc.yml`, `scripts/run_cdc.py`, `pipeline/stream_cdc.py`, and `pipeline/cdc_events.py` and unit tests.
- Phase 2 runs only with the Compose overlay (`docker-compose.cdc.yml`); the Phase 1 default compose file is unchanged.
- For readability, Kafka runs as a single-node KRaft broker with plaintext networking confined to the Compose network. Connect's REST API is bound to the host loopback only. These settings are **development-only**.
- A failure between Iceberg Bronze, Silver and Gold commits is recovered by **replaying** the micro-batch; writes are idempotent, but the three tables are **not committed atomically**.
- Unsupported CDC operations or malformed/invalid records deliberately **fail the batch**, rather than silently discarding data.
- Spark Kafka package dependencies are downloaded at startup (`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5`) and require outbound internet for initial startup.
- Spark starts with `startingOffsets=earliest`; after startup the persisted Structured Streaming checkpoint governs resume offsets.
- CDC is not instantaneous: micro-batch timing, snapshot processing, Kafka lag and resource limits affect end-to-end latency.
- Docker End-to-End has **not** been executed in this authoring environment. Verify on a Docker-enabled machine before claiming the phase is operational.

## Check

```sh
python -m unittest discover -s tests -v
docker compose -f docker-compose.yml -f docker-compose.cdc.yml --profile cdc config --quiet
```
