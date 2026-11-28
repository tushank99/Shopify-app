#!/usr/bin/env bash
# End-to-end run of the smart-meter pipeline on the local stack, checked against the simulator's ground truth.
#
# Prereqs (from repo root):
#   docker compose -f docker-compose.infra.yml up -d
#   docker compose -f docker-compose.infra.yml --profile app up -d --build ledger-service metering-service
#
#   bash metering-service/scripts/bench.sh [METERS]        (default 3000 meters x 96 readings = 288,000)
#
# Phase "main": all on-time readings, with duplicates, out-of-order delivery, bad records and suspicious values.
#   -> readings are aggregated hourly, the day is billed once it is quiet, bills go to the ledger.
# Phase "late": the readings that were held back arrive after the day was billed.
#   -> adjustments (differences only) are posted to the ledger.
# Finally every bill is re-published to prove that redelivery changes nothing in the ledger.
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: don't rewrite /app/... into C:/Program Files/...

METERS="${1:-3000}"
COMPOSE="docker compose -f docker-compose.infra.yml"
API="http://127.0.0.1:8098"
PSQL="$COMPOSE exec -T postgres psql -U ${LEDGER_DB_USER:-ledger} -d ledger_db -tA -c"
SIM="$COMPOSE run --rm --no-deps -T --entrypoint java metering-service -cp /app/metering-service.jar \
  -Dloader.main=com.shopify.metering.simulator.MeterSimulator org.springframework.boot.loader.launch.PropertiesLauncher"
DAY=$(node -e 'console.log(new Date(Date.now() + 5.5*3600e3 - 864e5).toISOString().slice(0,10))') # yesterday, IST

if [[ "${1:-}" == "latency" ]]; then
  # Paced run: publish below the service's capacity so the numbers are processing latency, not queue backlog.
  LMETERS="${2:-500}"; LRATE="${3:-1500}"
  # Each paced run needs a day whose readings are not stored yet (same day twice = all duplicates).
  LDAY=$(node -e "console.log(new Date(Date.now() + 5.5*3600e3 - ${LAT_DAY_OFFSET:-3}*864e5).toISOString().slice(0,10))")
  echo "== restart metering-service (fresh counters), then $LMETERS meters at $LRATE records/s on $LDAY"
  $COMPOSE restart metering-service >/dev/null
  until curl -sf "$API/api/stats" >/dev/null 2>&1; do sleep 2; done
  BASE=$($PSQL "SELECT count(*) FROM metering.meter_reading" | tr -d '[:space:]')
  OUT=$($SIM --brokers kafka:29092 --meters "$LMETERS" --phase main --date "$LDAY" --rate "$LRATE" | grep SIM_SUMMARY)
  EXPECT=$(node -e "const s=process.argv[1];const o=JSON.parse(s.slice(s.indexOf('{')));console.log(o.uniqueReadingsInDay-o.truth.lateReadings)" "$OUT")
  deadline=$((SECONDS + 300))
  until [[ "$($PSQL "SELECT count(*) FROM metering.meter_reading" | tr -d '[:space:]')" == "$((BASE + EXPECT))" ]]; do
    (( SECONDS > deadline )) && { echo "timeout waiting for ingestion"; exit 1; }; sleep 2
  done
  S=$(curl -s "$API/api/stats")
  node -e "const o=JSON.parse(process.argv[1]).ingestLatency;console.log('latency reading -> aggregate at $LRATE records/s: p50 '+o.p50Ms+' ms / p95 '+o.p95Ms+' ms / p99 '+o.p99Ms+' ms / max '+o.maxMs+' ms ('+o.samples+' samples)')" "$S"
  exit 0
fi

q() { $PSQL "$1" | tr -d '[:space:]'; }
json() { node -e "const s=process.argv[1];const o=JSON.parse(s.slice(s.indexOf('{')));console.log($2)" "$1"; }
wait_for() { # wait_for "<description>" "<sql returning a number>" <expected> [timeout_s]
  local deadline=$((SECONDS + ${4:-300})) cur=""
  while (( SECONDS < deadline )); do
    cur=$(q "$2"); [[ "$cur" == "$3" ]] && { echo "  $1: $cur"; return 0; }
    sleep 2
  done
  echo "  TIMEOUT waiting for $1 (last=$cur, expected=$3)"; return 1
}
dlt_count() { $COMPOSE exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic "$1" 2>/dev/null \
  | awk -F: '{s+=$3} END {print s+0}'; }

echo "== reset previous meter data (day $DAY, $METERS meters)"
$PSQL "TRUNCATE metering.meter_reading, metering.hourly_usage, metering.anomaly, metering.bill; DELETE FROM bill_entry WHERE meter_id LIKE 'MTR-%';" >/dev/null
DLT_BEFORE=$(dlt_count meter.readings-dlt)

echo "== phase main: publishing"
OUT=$($SIM --brokers kafka:29092 --meters "$METERS" --phase main --date "$DAY" | grep SIM_SUMMARY)
echo "$OUT" | cut -c1-260
MAIN_SENT=$(json "$OUT" 'o.sent'); MAIN_DUPS=$(json "$OUT" 'o.duplicatesSent'); MAIN_BAD=$(json "$OUT" 'o.badSent')
PUBLISH_RATE=$(json "$OUT" 'o.publishPerSecond')
UNIQUE_DAY=$(json "$OUT" 'o.uniqueReadingsInDay'); LATE_N=$(json "$OUT" 'o.truth.lateReadings')
EXPECT_MAIN=$((UNIQUE_DAY - LATE_N))

wait_for "readings stored (unique, on-time)" "SELECT count(*) FROM metering.meter_reading" "$EXPECT_MAIN"
INGEST=$($PSQL "SELECT count(*) || ' ' || round(extract(epoch FROM max(received_at) - min(received_at))::numeric, 2) FROM metering.meter_reading")
READINGS=${INGEST%% *}; INGEST_SECS=${INGEST##* }
INGEST_RATE=$(node -e "console.log(Math.round($READINGS / $INGEST_SECS))")
STATS=$(curl -s "$API/api/stats")

echo "== billing the day (automatic once readings stop arriving)"
wait_for "bills posted to Kafka" "SELECT count(*) FROM metering.bill WHERE kind='BILL' AND status='POSTED'" "$METERS" 180
wait_for "bills in the ledger" "SELECT count(*) FROM bill_entry WHERE kind='BILL' AND meter_id LIKE 'MTR-%'" "$METERS" 180

echo "== phase late: readings arriving after the day was billed"
OUT2=$($SIM --brokers kafka:29092 --meters "$METERS" --phase late --date "$DAY" | grep SIM_SUMMARY)
echo "$OUT2" | cut -c1-200
EXPECT_ADJ=$(json "$OUT2" 'o.truth.adjustments')
wait_for "all readings stored" "SELECT count(*) FROM metering.meter_reading" "$UNIQUE_DAY"
wait_for "adjustments in the ledger" "SELECT count(*) FROM bill_entry WHERE kind='ADJUSTMENT' AND meter_id LIKE 'MTR-%'" "$EXPECT_ADJ" 180

echo "== redelivery: re-publish every bill to bill.issued"
LEDGER_BEFORE=$(q "SELECT count(*) FROM bill_entry WHERE meter_id LIKE 'MTR-%'")
$PSQL "UPDATE metering.bill SET status='NEW', posted_at=NULL" >/dev/null
wait_for "bills re-posted" "SELECT count(*) FROM metering.bill WHERE status='NEW'" "0" 120
wait_for_log_count() { # ledger duplicate-delivery log lines >= number of re-published bills
  local deadline=$((SECONDS + 180)) n=0
  while (( SECONDS < deadline )); do
    n=$($COMPOSE logs ledger-service 2>/dev/null | grep -c "Duplicate bill eventId ignored" || true)
    (( n >= $1 )) && { echo "  ledger saw $n duplicate deliveries"; return 0; }
    sleep 3
  done
  echo "  TIMEOUT: ledger saw $n of $1 duplicate deliveries"
}
wait_for_log_count "$LEDGER_BEFORE"
LEDGER_AFTER=$(q "SELECT count(*) FROM bill_entry WHERE meter_id LIKE 'MTR-%'")
DUPES_IGNORED=$($COMPOSE logs ledger-service 2>/dev/null | grep -c "Duplicate bill eventId ignored" || true)

# ---- verification against ground truth ---------------------------------------------------------------------
TRUTH=$(json "$OUT2" 'JSON.stringify(o.truth)')
T_BILLS=$(json "$TRUTH" 'o.bills'); T_KWH=$(json "$TRUTH" 'o.totalKwh'); T_AMT=$(json "$TRUTH" 'o.amount')
T_FLAGGED=$(json "$TRUTH" 'o.flaggedReadings')
L_KWH=$(q "SELECT COALESCE(sum(peak_kwh + offpeak_kwh), 0) FROM bill_entry WHERE meter_id LIKE 'MTR-%'")
L_AMT=$(q "SELECT COALESCE(sum(amount), 0) FROM bill_entry WHERE meter_id LIKE 'MTR-%'")
L_BILLS=$(q "SELECT count(*) FROM bill_entry WHERE kind='BILL' AND meter_id LIKE 'MTR-%'")
L_ADJ=$(q "SELECT count(*) FROM bill_entry WHERE kind='ADJUSTMENT' AND meter_id LIKE 'MTR-%'")
DUP_POSTINGS=$(q "SELECT count(*) - count(DISTINCT (meter_id, period_start, revision)) FROM bill_entry WHERE meter_id LIKE 'MTR-%'")
ANOMALY_ROWS=$(q "SELECT count(*) FROM metering.anomaly")
FLAGGED_READINGS=$(q "SELECT count(*) FROM metering.meter_reading WHERE flags IS NOT NULL")
DLT_AFTER=$(dlt_count meter.readings-dlt)
LAT=$($PSQL "SELECT round((percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM e.ingested_at - b.created_at)))::numeric, 3) || ' / ' || round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM e.ingested_at - b.created_at)))::numeric, 3) FROM metering.bill b JOIN bill_entry e ON e.bill_id = b.bill_id")
STATS2=$(curl -s "$API/api/stats")

ok() { [[ "$1" == "$2" ]] && echo "OK" || echo "MISMATCH (expected $2)"; }
echo
echo "================ RESULTS ($METERS meters, day $DAY) ================"
echo "published (main phase)        : $MAIN_SENT records at $PUBLISH_RATE/s (incl. $MAIN_DUPS duplicates, $MAIN_BAD bad)"
echo "unique readings stored        : $READINGS in $INGEST_SECS s  ->  $INGEST_RATE readings/s sustained into Postgres"
echo "duplicates dropped            : $(json "$STATS" 'o.duplicatesDropped') (main phase)"
echo "dead-lettered (bad records)   : $((DLT_AFTER - DLT_BEFORE))   expected $MAIN_BAD  $(ok $((DLT_AFTER - DLT_BEFORE)) "$MAIN_BAD")"
echo "flagged readings (stored)     : $FLAGGED_READINGS  (truth $T_FLAGGED)  $(ok "$FLAGGED_READINGS" "$T_FLAGGED"); anomaly rows $ANOMALY_ROWS"
echo "bills in ledger               : $L_BILLS  (expected $T_BILLS)  $(ok "$L_BILLS" "$T_BILLS")"
echo "adjustments in ledger         : $L_ADJ  (expected $EXPECT_ADJ)  $(ok "$L_ADJ" "$EXPECT_ADJ")"
echo "billed kWh in ledger          : $L_KWH  (truth $T_KWH)  $(node -e "console.log(Math.abs($L_KWH-$T_KWH)<1e-6?'OK':'MISMATCH')")"
echo "billed amount in ledger       : $L_AMT  (truth $T_AMT)  $(node -e "console.log(Math.abs($L_AMT-$T_AMT)<0.005?'OK':'MISMATCH')")"
echo "duplicate postings            : $DUP_POSTINGS   (after re-publishing all bills: ledger rows $LEDGER_BEFORE -> $LEDGER_AFTER, ledger logged $DUPES_IGNORED duplicate deliveries)"
echo "latency reading -> aggregate  : run 'bash metering-service/scripts/bench.sh latency' (paced below capacity; this run is saturated)"
echo "latency bill created -> ledger: p50 / p95 = $LAT s"
