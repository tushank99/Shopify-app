# dlt-inspector (Go)

Operator tool for `order.placed-dlt`: see which order events dead-lettered in the ledger, and safely
re-publish them to `order.placed`. It runs alongside the existing pipeline (Node outbox relay → Kafka →
Spring ledger); neither of those services changes.

| Endpoint | What it does |
|---|---|
| `GET /health` | Liveness check |
| `GET /metrics` | Prometheus counters: `dlt_messages_seen_total`, `dlt_messages_replayed_total`, `dlt_replay_failed_total` |
| `GET /dlt/messages?limit=100` | Lists DLT records with id (`<partition>-<offset>`), key, eventId, error reason/class, original topic, age |
| `POST /dlt/replay/{id}` | Re-publishes one record. Poison pills (not a valid order.placed shape) return 422 unless `?force=true` |
| `POST /dlt/replay-all?workers=8&includeInvalid=false&limit=0` | Replays every DLT record through a goroutine worker pool; returns counts and `durationMs` |

## Why replay is safe

- The key, the value and the `event-id` header stay exactly as they were. The `eventId` the outbox relay
  assigned is the idempotency key, and the ledger inserts with `INSERT ... ON CONFLICT (event_id) DO NOTHING`.
  Replaying an event that is already in the ledger, or replaying the same event twice, does not change any row.
- Spring's `kafka_dlt-*` headers are dropped and `redriven-from: order.placed-dlt:<p>:<o>` is added.
- `order.placed-retry-N` is mapped back to `order.placed`.
- Records are published with acks=all and the murmur2 partitioner, so each key lands on the same
  partition as before.
- Listing uses no consumer group and commits no offsets. Kafka is append-only, so replayed records stay
  in the DLT. Running replay again is harmless.
- `context.Context` carries per-request timeouts (`REQUEST_TIMEOUT`, default 2m). On SIGTERM the server
  drains in-flight requests for up to `SHUTDOWN_TIMEOUT` (default 20s). If they are still running after
  that, it cancels them and the workers stop taking new messages.

## Run

```bash
docker compose -f docker-compose.infra.yml up -d
docker compose -f docker-compose.infra.yml --profile app up -d --build ledger-service dlt-inspector
curl localhost:8097/dlt/messages
curl -X POST "localhost:8097/dlt/replay-all?workers=8"
```

Locally without Docker: `cd dlt-inspector && KAFKA_BROKERS=localhost:9092 go run ./cmd/dlt-inspector`

Env: `KAFKA_BROKERS`, `DLT_TOPIC` (order.placed-dlt), `DEFAULT_TOPIC` (order.placed), `REPLAY_WORKERS` (8),
`PORT` (8097), `REQUEST_TIMEOUT`, `SHUTDOWN_TIMEOUT`.

## Test

```bash
cd dlt-inspector && go test ./...
```

These are table-driven unit tests: the handlers run through `httptest` against a fake source and publisher,
and the worker-pool tests check concurrency limits, failure counting and that the idempotency key is kept.

## Benchmark: 1 vs 8 workers, plus the duplicate check

```bash
bash dlt-inspector/scripts/bench.sh 2000
```

The script seeds N valid events onto the DLT with `dlt-seed`, replays them with 1 worker, then replays the
same events again with 8 workers. It reports both durations, plus the new `ledger_entry` rows after each
pass: N after the first pass, 0 after the second.

| Metric | Value |
|---|---|
| N messages replayed | 10,000 per pass (20,000 total) |
| 1 worker | 61.8 s |
| 8 workers | 7.2 s (~8.6x faster) |
| New ledger rows | +10,000 after pass 1, +0 after pass 2 |
| Duplicate ledger postings | 0 |
| Image size | 25.1 MB |

Measured 2026-11-24 on a local Docker stack: single-node Kafka 3.8, Postgres 16, the Spring ledger, Windows 11.

## Second pipeline: meter readings

The same binary serves `meter.readings-dlt` (written by metering-service for malformed readings and for batches that
outlived a database outage). Start it with `DLT_TOPIC=meter.readings-dlt DEFAULT_TOPIC=meter.readings` (compose service
`dlt-inspector-meters`, port 8099). A reading is replayable when it is still structurally valid; its idempotency key is
`meterId@ts`, which is also the primary key the metering store dedupes on.
