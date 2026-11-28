# metering-service

Smart-meter ingestion and time-of-use billing. Meters publish interval readings to Kafka; this service validates and
de-duplicates them, rolls them up to hourly kWh, flags suspicious values, bills each meter per day against a peak /
off-peak tariff, and posts every bill to the existing ledger. It is a separate Spring Boot service: the Node store and
its outbox relay are untouched.

```
simulator --> meter.readings --> metering-service --> Postgres (schema "metering")
                                   |  bad records --> meter.readings-dlt  (list / replay with dlt-inspector)
                                   '-- bills (outbox) --> bill.issued --> ledger-service --> bill_entry
```

## What it does

| Step | How |
|---|---|
| **Validate** | `ReadingParser`: valid JSON object, `MTR-<digits>` meter id, ISO-8601 `ts` (not in the future), numeric `kwh` and `voltage`. Anything structurally broken goes to `meter.readings-dlt` with the standard `kafka_dlt-*` headers. |
| **De-duplicate** | `INSERT ... ON CONFLICT (meter_id, reading_ts) DO NOTHING`. Only newly inserted readings reach the aggregate, so a duplicate can never double-count: within a batch, across batches, or after a replay. |
| **Late / out-of-order** | Hourly buckets come from the reading's own timestamp (event time), so arrival order is irrelevant. Hours are tariff-zone hours (Asia/Kolkata is UTC+5:30, so they start at :30 past the UTC hour). |
| **Aggregate** | `hourly_usage`: kWh per meter and hour, upserted in the same transaction as the readings. |
| **Anomalies** | `ZERO`, `NEGATIVE`, `SPIKE` (more than 6 kWh in 15 minutes), `VOLTAGE_LOW` / `VOLTAGE_HIGH` (outside 207-253 V). Flagged readings are stored and listed at `/api/anomalies`, but excluded from billing until reviewed. |
| **Bill** | One billing day per meter (tariff-zone midnight to midnight), peak 18:00-22:00 at 9.50 and off-peak at 6.00 per kWh. A day is billed when it is over and no reading for it has been aggregated for 20 s. |
| **Late data after billing** | The bill is never rewritten. A later reading creates an **adjustment** (revision 1, 2, ...) holding only the difference in kWh and amount. |
| **Post to ledger** | `bill` doubles as a transactional outbox. A publisher sends rows to `bill.issued` and marks them posted. `billId` is `<meter>:<periodStart>:r<revision>`, so a redelivery changes nothing: the ledger's `bill_entry` has `event_id` as primary key (`ON CONFLICT DO NOTHING`) and a unique `bill_id`. |

Ledger side: `contracts/bill.issued.v1.schema.json`, migration `V2__bill_entry.sql`, `BillIssuedListener` (same retry and
dead-letter routing as the order listener).

## API (port 8098 in compose)

| Endpoint | |
|---|---|
| `GET /api/stats` | pipeline counters, ingest latency percentiles, table totals |
| `GET /api/anomalies?kind=SPIKE&limit=50` | recent flagged readings |
| `GET /api/meters/{id}/usage?date=2026-11-26` | hourly kWh for one day |
| `GET /api/meters/{id}/bills` | bills and adjustments for a meter |
| `POST /api/billing/run?date=2026-11-26[&force=true]` | bill a day now (409 if it is still open or still receiving readings) |

## Run

```bash
docker compose -f docker-compose.infra.yml up -d
docker compose -f docker-compose.infra.yml --profile app up -d --build ledger-service metering-service
bash metering-service/scripts/bench.sh 3000
```

The simulator is part of the service jar: `com.shopify.metering.simulator.MeterSimulator` (invoked by the script
through `PropertiesLauncher`). It is deterministic from `--seed`, so it also prints the exact totals the ledger must
end up with, and the script compares against them.

## Measured results

3,000 meters x 96 readings (288,000 readings) for one day, local Docker stack on Windows 11 (8 CPUs, 8 GB for the
Docker VM, single-node Kafka 3.8, Postgres 16, one metering instance with three consumer threads). Simulated data.

| Metric | Result |
|---|---|
| Records published, main phase | 286,418 (5,536 duplicates, 1,425 bad), at 8,174 per second |
| Sustained ingest into Postgres | **2,131 readings per second** (279,457 unique readings in 131 s, while the publisher was far ahead) |
| Duplicates dropped | 5,536 on the main phase, equal to the number of duplicates the simulator sent |
| Bad records dead-lettered | 1,425 of 1,425 expected |
| Flagged readings | 2,882, matching the simulator's count exactly |
| Bills / adjustments in the ledger | 3,000 / 2,833, matching the simulator's count exactly |
| Billed kWh / amount in the ledger | 48,087.391 kWh / 350,800.68, equal to the simulator's totals |
| Duplicate postings | **0**. Re-publishing all 5,833 bills left the ledger at 5,833 rows; it logged 5,833 duplicate deliveries |
| Reading to aggregate, paced at 1,500 records per second | p50 2.8 s, p95 6.7 s, p99 7.5 s (46,535 samples, measured right after a service restart, so it includes warm-up) |
| Bill created to ledger posted, 3,000 bills at once | p50 17.8 s, p95 32.0 s |

Reading the numbers: the publisher (8,174 per second) was well ahead of ingest (2,131 per second), so the first
latency figure from a saturated run would only measure queue backlog; that is why latency is measured separately with
the publisher paced below capacity (`bash metering-service/scripts/bench.sh latency 500 1500`, with
`LAT_DAY_OFFSET` set to a different day for each repeat). I did not profile where the ingest ceiling comes from.
Each of the three consumer threads writes batches of up to 500 readings in one transaction. The bill-to-ledger figure
is a burst of 3,000 bills draining through the ledger's per-record consumer.
