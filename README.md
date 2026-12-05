# transfer_ledger

A double-entry ledger in Java and Spring Boot that posts each transfer exactly once under retries and crashes.
Design: [docs/DESIGN.md](docs/DESIGN.md). Work in progress.

## Status

| Phase | What | State |
|---|---|---|
| 0 | Repo, Maven skeleton, Compose Postgres, CI | done |
| 1 | The ledger: accounts, `POST /transfers`, idempotency, locking, DB guards | done |
| 2 | Transactional outbox, Kafka relay, statement-service with an inbox | done |
| 3 | Load and chaos runs with an invariant checker | next |

## What phase 1 guarantees, and the test that proves it

| Guarantee | Test |
|---|---|
| A retry after commit replays the stored response (F1) | `IdempotencyIT.retryAfterCommitReplays` |
| 20 concurrent requests with one key post once (F2) | `IdempotencyIT.concurrentDuplicatesPostOnce` |
| A key reused with a different body gets 409 (F3) | `IdempotencyIT.keyReusedWithDifferentBodyIsRejected` |
| An invalid request never uses up its key (F4) | `IdempotencyIT.invalidRequestsDoNotConsumeTheKey` |
| A failure mid-transaction leaves nothing behind (F5) | `PostingIT.failureMidTransactionLeavesNothing` |
| Transfers sharing an account never deadlock (F6) | `PostingIT.sharedAccountsDoNotDeadlock`, `LockOrderIT` |
| A posted transfer has two entries that sum to zero, checked at commit (G1) | `LedgerGuardsIT` |
| The journal is append-only, and customers cannot go below zero (G3) | `LedgerGuardsIT` |
| All invariants hold after a random concurrent run with duplicate sends | `RandomTransfersIT` + [`bench/check.sql`](bench/check.sql) |

`LockOrderIT` reproduces the deadlock found in design review (insert first, then `FOR UPDATE`) and shows that
both fixes avoid it.

## What phase 2 adds

```
POST /transfers ─▶ ledger-api ─▶ ledger-db: transfer + entries + outbox row, one transaction
                                        │
                     ledger-relay ◀─────┘  read batch → send → wait for acks → mark (no DB transaction held)
                                        │
                     Kafka  ledger.transfer-posted.v1  (key = transfer id, at-least-once)
                                        │
                     statement-service ─▶ statements-db: inbox + lines + daily totals, one transaction per record
```

| Guarantee | Test |
|---|---|
| A posted transfer has exactly one event, written in its own transaction. A rejection has none (G5) | `OutboxIT`, `bench/check.sql` |
| Relay dies after Kafka acked, before marking: republished with the same `event_id` (F7) | `OutboxCrashIT` |
| Kafka down: transfers still post, rows are not blamed, the relay drains afterwards (F8) | `OutboxIT.brokerDownThenUp` |
| A row Kafka always rejects is quarantined after 10 tries, and later rows still flow (F9) | `OutboxIT.poisonRowIsQuarantinedAndLaterRowsFlow` |
| A redelivered event is applied once, after a crash on either side of the DB commit (F10, F11) | `InboxIT` |
| A database error is retried until it works, never dead-lettered (F12) | `ConsumerIT` |
| A malformed or invalid record goes to the DLT, and the partition keeps flowing (F13) | `DeadLetterIT` |
| Both services agree on the event format | `contracts/transfer-posted.v1.json`, used by `OutboxIT` and `EventParserTest` |

**End to end.** [`scripts/relay-crash-demo.sh`](scripts/relay-crash-demo.sh) runs all three processes, halts the relay
in the crash window, restarts it, and reconciles the statements against the ledger:

```
events posted (outbox rows)        210
records on the topic               310
distinct event_ids on the topic    210
duplicates on the topic            100
duplicates skipped by the inbox    100
statement lines = journal entries  yes
daily totals = journal totals      yes
check.sql violations               0
PASS
```

One local run on an Apple Silicon Mac with one Compose broker. Phase 3 adds load, more fault types and repeated
runs.

## Run it

Needs JDK 25 and Docker. Compose starts both Postgres databases and one Kafka broker.

```sh
docker compose up -d --wait
cd ledger-service && ./mvnw -q -DskipTests package && cd ..
cd statement-service && ./mvnw -q -DskipTests package && cd ..
java -jar ledger-service/target/ledger-service-0.0.1-SNAPSHOT.jar
java -jar ledger-service/target/ledger-service-0.0.1-SNAPSHOT.jar --spring.profiles.active=relay
java -jar statement-service/target/statement-service-0.0.1-SNAPSHOT.jar
```

Run each `java -jar` in its own terminal. The API listens on 8080, statement-service on 8081, the relay on 8082
(health and metrics only).

Tests: unit tests (`*Test`, Surefire) and integration tests (`*IT`, Failsafe, Postgres and Kafka in Testcontainers):

```sh
cd ledger-service && ./mvnw verify && cd ..
cd statement-service && ./mvnw verify && cd ..
```

The crash demo above (it resets the Compose stack):

```sh
scripts/relay-crash-demo.sh
```

Check the ledger invariants on the local database. Every returned row is a violation:

```sh
docker compose exec -T ledger-db psql -U ledger -d ledger < bench/check.sql
```

## API

Amounts are integers in minor units (cents). Money enters through an `external` account.

```sh
curl -s -X POST localhost:8080/accounts -H "Content-Type: application/json" \
  -d '{"kind":"customer","currency":"USD"}'

curl -s -i -X POST localhost:8080/transfers -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-1234-payment" \
  -d '{"fromAccountId":"<uuid>","toAccountId":"<uuid>","amountMinor":2500,"currency":"USD"}'
```

| Endpoint | Answers |
|---|---|
| `POST /accounts` | 201 with the account. 400 for an unknown kind or currency |
| `GET /accounts/{id}` | 200 with the balance, or 404 |
| `POST /transfers` | 201 posted. 422 for insufficient funds (stored, so final for that key) or a currency mismatch (not stored). 409 key reused. 404 unknown account. 400 invalid. 503 busy: retry with the same key |
| `GET /transfers/{id}` | 200 with both journal entries, or 404 |

A replay returns the original status and body, plus the header `Idempotent-Replayed: true`. Errors are
`application/problem+json` with a `code` field.

statement-service (port 8081) is eventually consistent. `asOf` is the time of the newest event it applied.

| Endpoint | Answers |
|---|---|
| `GET /accounts/{id}/statement?afterEntryId=0&limit=100` | Lines in `entry_id` order, `nextAfterEntryId` for the next page, `asOf` |
| `GET /accounts/{id}/daily-totals` | Debits, credits and entry count per UTC day |
