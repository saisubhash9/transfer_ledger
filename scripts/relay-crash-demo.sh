#!/usr/bin/env bash
# Phase 2 proof: kill the outbox relay after Kafka acked a batch but before it marked the rows.
# On restart the relay publishes that batch again, so the topic holds duplicates. The statement
# service's inbox must absorb them: its totals must still match the ledger exactly.
#
# WARNING: this resets the local Compose stack (docker compose down -v), wiping both databases
# and Kafka. Needs JDK 25, Docker, curl and python3. Ports 8080-8082 must be free. Works with
# the bash 3.2 that ships with macOS.
#
#   scripts/relay-crash-demo.sh            # 200 transfers
#   TRANSFERS=1000 scripts/relay-crash-demo.sh

set -euo pipefail
cd "$(dirname "$0")/.."

TRANSFERS=${TRANSFERS:-200}
ACCOUNTS=10
TOPIC=ledger.transfer-posted.v1
LEDGER_JAR=ledger-service/target/ledger-service-0.0.1-SNAPSHOT.jar
STATEMENT_JAR=statement-service/target/statement-service-0.0.1-SNAPSHOT.jar
LOGS=bench/tmp/relay-crash
API=http://localhost:8080
PIDS=()

log() { printf '\n== %s\n' "$*"; }
ledger_sql() { docker compose exec -T ledger-db psql -U ledger -d ledger -tAc "$1"; }
statements_sql() { docker compose exec -T statements-db psql -U statements -d statements -tAc "$1"; }
json_field() { python3 -c "import sys, json; print(json.load(sys.stdin)['$1'])"; }
wait_for() { # wait_for <description> <seconds> <command...>
  local what=$1 seconds=$2; shift 2
  for _ in $(seq 1 $((seconds * 2))); do "$@" > /dev/null 2>&1 && return 0; sleep 0.5; done
  echo "timed out waiting for $what" >&2; exit 1
}
start() { # start <name> <java args...>
  local name=$1; shift
  java -jar "$@" > "$LOGS/$name.log" 2>&1 &
  PIDS+=($!)
  LAST_PID=$!
}
cleanup() { [[ ${#PIDS[@]} -eq 0 ]] || for pid in "${PIDS[@]}"; do kill "$pid" 2> /dev/null || true; done; }
trap cleanup EXIT

mkdir -p "$LOGS"
log "building jars (tests skipped; run ./mvnw verify for those)"
(cd ledger-service && ./mvnw -q -B -DskipTests package)
(cd statement-service && ./mvnw -q -B -DskipTests package)

log "fresh Compose stack"
docker compose --profile apps --profile tools --profile observability down -v > /dev/null 2>&1
docker compose up -d --wait > /dev/null 2>&1

log "ledger API on :8080"
start api "$LEDGER_JAR"
wait_for "the API" 60 curl -sf "$API/actuator/health"

log "seeding $ACCOUNTS accounts through the posting path, then $TRANSFERS transfers"
account() { curl -sf -X POST "$API/accounts" -H 'Content-Type: application/json' -d "{\"kind\":\"$1\",\"currency\":\"USD\"}" | json_field id; }
transfer() { curl -s -o /dev/null -w '%{http_code}' -X POST "$API/transfers" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: demo-$1" -d "{\"fromAccountId\":\"$2\",\"toAccountId\":\"$3\",\"amountMinor\":$4,\"currency\":\"USD\"}"; }
EXTERNAL=$(account external)
CUSTOMERS=()
for i in $(seq 1 $ACCOUNTS); do
  customer=$(account customer)
  CUSTOMERS+=("$customer")
  transfer "fund-$i" "$EXTERNAL" "$customer" 1000000 > /dev/null
done
for i in $(seq 1 "$TRANSFERS"); do
  from=$((RANDOM % ACCOUNTS)); to=$(((from + 1 + RANDOM % (ACCOUNTS - 1)) % ACCOUNTS))
  transfer "t-$i" "${CUSTOMERS[$from]}" "${CUSTOMERS[$to]}" $((1 + RANDOM % 5000)) > /dev/null
done
EVENTS=$(ledger_sql "SELECT count(*) FROM outbox")
echo "outbox rows waiting: $EVENTS"

log "relay with the fault armed: it halts after Kafka acks its first batch, before marking it"
start relay-crash "$LEDGER_JAR" --spring.profiles.active=relay --ledger.fault=relay-after-ack
RELAY_PID=$LAST_PID
set +e; wait "$RELAY_PID"; RELAY_EXIT=$?; set -e
echo "relay exit code: $RELAY_EXIT (137 = halted by the fault hook)"
[[ $RELAY_EXIT == 137 ]] || { echo "the fault did not fire" >&2; exit 1; }
echo "outbox rows still unpublished: $(ledger_sql "SELECT count(*) FROM outbox WHERE published_at IS NULL")"

log "statement-service on :8081 applies the first batch"
start statements "$STATEMENT_JAR"
wait_for "the first batch to be applied" 90 bash -c \
  "[[ \$(docker compose exec -T statements-db psql -U statements -d statements -tAc 'SELECT count(*) FROM inbox' 2> /dev/null) -gt 0 ]]"
sleep 2
echo "applied so far: $(statements_sql "SELECT count(*) FROM inbox")"

log "relay restarted without the fault: it republishes the unmarked batch, then the rest"
start relay "$LEDGER_JAR" --spring.profiles.active=relay
wait_for "the outbox to drain" 120 bash -c \
  "[[ \$(docker compose exec -T ledger-db psql -U ledger -d ledger -tAc 'SELECT count(*) FROM outbox WHERE published_at IS NULL') == 0 ]]"
wait_for "statements to catch up" 120 bash -c \
  "[[ \$(docker compose exec -T statements-db psql -U statements -d statements -tAc 'SELECT count(*) FROM inbox') == $EVENTS ]]"

log "results"
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic "$TOPIC" --from-beginning --timeout-ms 10000 --formatter-property print.headers=true --formatter-property print.value=false \
  2> /dev/null | grep -o 'event_id:[0-9a-f-]*' > "$LOGS/topic-event-ids.txt" || true
ON_TOPIC=$(wc -l < "$LOGS/topic-event-ids.txt" | tr -d ' ')
DISTINCT=$(sort -u "$LOGS/topic-event-ids.txt" | wc -l | tr -d ' ')
SKIPPED=$( (curl -sf http://localhost:8081/actuator/metrics/statements.duplicates.skipped || echo '{"measurements":[{"value":0}]}') \
  | python3 -c "import sys, json; print(int(json.load(sys.stdin)['measurements'][0]['value']))")

ledger_sql "SELECT id, account_id, amount_minor, balance_after_minor FROM journal_entries ORDER BY id" > "$LOGS/journal.txt"
statements_sql "SELECT entry_id, account_id, amount_minor, balance_after_minor FROM statement_lines ORDER BY entry_id" > "$LOGS/statement-lines.txt"
ledger_sql "SELECT account_id, coalesce(sum(-amount_minor) FILTER (WHERE amount_minor < 0), 0),
                   coalesce(sum(amount_minor) FILTER (WHERE amount_minor > 0), 0), count(*)
              FROM journal_entries GROUP BY account_id ORDER BY account_id" > "$LOGS/journal-totals.txt"
statements_sql "SELECT account_id, sum(debits_minor), sum(credits_minor), sum(entry_count)
                  FROM daily_totals GROUP BY account_id ORDER BY account_id" > "$LOGS/statement-totals.txt"
VIOLATIONS=$(docker compose exec -T ledger-db psql -U ledger -d ledger -tA < bench/check.sql | grep -c . || true)

LINES_MATCH=no; diff -q "$LOGS/journal.txt" "$LOGS/statement-lines.txt" > /dev/null && LINES_MATCH=yes
TOTALS_MATCH=no; diff -q "$LOGS/journal-totals.txt" "$LOGS/statement-totals.txt" > /dev/null && TOTALS_MATCH=yes

cat <<EOF
events posted (outbox rows)        $EVENTS
records on the topic               $ON_TOPIC
distinct event_ids on the topic    $DISTINCT
duplicates on the topic            $((ON_TOPIC - DISTINCT))
duplicates skipped by the inbox    $SKIPPED
statement lines = journal entries  $LINES_MATCH
daily totals = journal totals      $TOTALS_MATCH
check.sql violations               $VIOLATIONS
logs and diffs                     $LOGS/
EOF

[[ $((ON_TOPIC - DISTINCT)) -gt 0 && $SKIPPED == $((ON_TOPIC - DISTINCT)) && $LINES_MATCH == yes \
   && $TOTALS_MATCH == yes && $VIOLATIONS == 0 ]] && echo "PASS" || { echo "FAIL"; exit 1; }
