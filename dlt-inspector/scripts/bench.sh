#!/usr/bin/env bash
# Measures replay time with 1 vs 8 workers and checks the ledger for duplicate postings.
#
# Prereqs (from repo root):
#   docker compose -f docker-compose.infra.yml up -d
#   docker compose -f docker-compose.infra.yml --profile app up -d --build ledger-service dlt-inspector
#
#   bash dlt-inspector/scripts/bench.sh [N]       (default N=2000)
#
# Flow:
#   1. seed N valid events onto order.placed-dlt
#   2. replay-all with 1 worker  -> ledger should grow by exactly N
#   3. replay-all with 8 workers -> same N events again; ledger must NOT grow (idempotent on event_id)
# The second pass also replays the first batch, so both passes publish the same number of messages.
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: don't rewrite /dlt-seed into C:/Program Files/...

N="${1:-2000}"
COMPOSE="docker compose -f docker-compose.infra.yml"
API="http://127.0.0.1:8097"
PSQL="$COMPOSE exec -T postgres psql -U ${LEDGER_DB_USER:-ledger} -d ledger_db -tA -c"

ledger_count() { $PSQL "SELECT count(*) FROM ledger_entry;" | tr -d '[:space:]'; }
dlt_count() { curl -s "$API/dlt/messages?limit=100000" | sed -E 's/.*"count":([0-9]+).*/\1/'; }
wait_for_ledger() { # wait until the ledger stops changing
  local prev=-1 cur
  for _ in $(seq 1 120); do
    cur=$(ledger_count)
    [[ "$cur" == "$prev" && "$cur" -ge "$1" ]] && { echo "$cur"; return; }
    prev=$cur; sleep 2
  done
  echo "$cur"
}

echo "== seeding $N events onto order.placed-dlt"
$COMPOSE run --rm --no-deps --entrypoint /dlt-seed dlt-inspector -brokers kafka:29092 -n "$N"
DLT_TOTAL=$(dlt_count)
echo "DLT now holds $DLT_TOTAL records"

BEFORE=$(ledger_count)
echo "ledger_entry rows before: $BEFORE"

echo "== replay-all, 1 worker"
R1=$(curl -s -X POST "$API/dlt/replay-all?workers=1")
echo "$R1"
AFTER1=$(wait_for_ledger $((BEFORE + N)))
echo "ledger_entry rows after pass 1: $AFTER1 (+$((AFTER1 - BEFORE)), expected +$N)"

echo "== replay-all, 8 workers (same events again)"
R8=$(curl -s -X POST "$API/dlt/replay-all?workers=8")
echo "$R8"
sleep 5
AFTER8=$(wait_for_ledger "$AFTER1")
echo "ledger_entry rows after pass 2: $AFTER8 (+$((AFTER8 - AFTER1)), expected +0)"

DUPES=$($PSQL "SELECT count(*) - count(DISTINCT order_id) FROM ledger_entry;" 2>/dev/null | tr -d '[:space:]' || echo "n/a")

ms() { echo "$1" | sed -E 's/.*"durationMs":([0-9.]+).*/\1/'; }
rp() { echo "$1" | sed -E 's/.*"replayed":([0-9]+).*/\1/'; }
echo
echo "================ RESULTS ================"
echo "messages per pass        : $(rp "$R1") (1 worker) / $(rp "$R8") (8 workers)"
echo "replay time, 1 worker    : $(ms "$R1") ms"
echo "replay time, 8 workers   : $(ms "$R8") ms"
echo "new ledger rows pass 1   : $((AFTER1 - BEFORE))"
echo "new ledger rows pass 2   : $((AFTER8 - AFTER1))   <- duplicates created by replay"
echo "rows with duplicate order: $DUPES"
echo "image size               : $(docker image ls --format '{{.Size}}' shopify-infra-dlt-inspector 2>/dev/null | head -1)"
