# Phase 3 (step 1) — Operational monitoring and local alerting

This phase begins with **observability**, not production infrastructure migration.
The existing Phase 2 streaming path is still a draft until its end-to-end integration passes.

## What is monitored?

| Check | Source | Healthy when |
| --- | --- | --- |
| Debezium connector | Kafka Connect REST status | Connector and all tasks are RUNNING |
| Spark CDC consumer | Docker Compose service state | \`spark-cdc\` is running |
| Gold output | \`output/daily_sales.csv\` | CSV exists and values are readable/valid |
| Report publication age | CSV filesystem modification time | Informational unless a threshold is explicitly set |

**Important:** Report publication age is **not the same as CDC lag**. A healthy streaming pipeline may have no new orders for hours; in that case, the last published report legitimately stays old. Do not configure \`--max-report-age-seconds\` without an explicit business expectation of report refreshes.

## Usage (host terminal)

Run the Phase 2 stack as described in [Phase 2 documentation](phase2-cdc.md), then:

\`\`\`sh
python scripts/monitor_pipeline.py
python scripts/monitor_pipeline.py --watch --interval-seconds 30
\`\`\`

By default, the command exits nonzero if any essential check is unhealthy, so it can also be used from a local scheduler or CI. The \`--watch\` option continuously checks until stopped with Ctrl+C.

If business requirements demand regular publication, use an explicit age threshold:

\`\`\`sh
python scripts/monitor_pipeline.py --max-report-age-seconds 300
\`\`\`

Output files are intentionally ignored by Git:

- \`output/monitoring/status.json\`: latest health status with per-check metrics
- \`output/monitoring/alerts.jsonl\`: local append-only status transitions

Alerts occur on transition into an unhealthy state and on recovery. Repeated unhealthy checks are deduplicated until the state changes. Alerts always go to the local JSONL file and stderr.

### Optional webhook (local development)

Set \`LAKEHOUSE_ALERT_WEBHOOK_URL\` to an **HTTPS** endpoint expecting a JSON POST and run \`--watch\`. The URL must not be committed to Git. No webhook is configured by default. Local alerts are preserved if outbound delivery fails; remote delivery is best-effort, without retry guarantees or a queue.

This lightweight monitor does not claim to implement production-quality on-call delivery, authentication, rate limiting, tracing, Kafka consumer lag, end-to-end freshness, or OpenTelemetry/Prometheus. Those require durable metrics collection, audited alert routing and security controls.

## Integration test diagnostics

The initial Phase 2 integration job on December 4, 2026 failed because \`tests/phase2_smoke.py\` could not verify the initial expected report, even though its logs show Debezium emitted six events and Spark logged that micro-batch 0 processed six events. The original smoke test reported \`last report=None\`, which was insufficient to tell whether the CSV was missing or malformed.

Phase 3 adds **diagnostic details only** to the smoke test and failure log collection, rather than guessing at the root cause. The integration workflow must pass before Phase 2 and Phase 3 are called end-to-end complete.

## Validation

\`\`\`sh
python -m unittest discover -s tests -v
docker compose -f docker-compose.yml -f docker-compose.cdc.yml --profile cdc config --quiet
\`\`\`

No real customer data or credentials should be sent to a webhook. Run monitoring only from a trusted environment.
