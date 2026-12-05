# transfer_ledger

[![ci](https://github.com/saisubhash9/transfer_ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/saisubhash9/transfer_ledger/actions/workflows/ci.yml)

A double-entry money ledger in Java 25 and Spring Boot 4 that posts every transfer exactly once, even when clients
retry, requests race, processes die at the worst moment and databases go away. Posted transfers reach Kafka through a
transactional outbox, and a second service builds account statements from those events with an inbox that makes
redelivery harmless. The point of the project is the proof: a load run with deliberate duplicates and crashes,
judged by a reconciler that compares the client's log, the ledger, Kafka and the statements.

**Stack:** Java 25, Spring Boot 4.2, PostgreSQL 17, Kafka 4.4 (KRaft), Flyway, JUnit 5, Testcontainers, k6, Docker
Compose, Prometheus, Grafana, GitHub Actions.

## Results

<!-- results:start -->
### Correctness under faults (`make chaos`)

**PASS**: 10,000 logical transfers at 100/s over 1,000 accounts (9,446 posted, 554 rejected for insufficient funds), 12,637 HTTP requests. 2,537 were sent twice on purpose (797 of them at the same moment) and 100 reused a key with a different body. During the load the leading relay was killed 3 times in the ack-before-mark window, the consumer 2 times after its DB commit, statements-db was down for 31 s and ledger-db restarted once.

| Result | Value |
|---|---|
| Events republished to Kafka by relay crashes | 15 |
| Events applied twice | 0 |
| Transfers that disagree with the client's log | 0 |
| Balance or journal violations (`check.sql`) | 0 |
| Dead-lettered or quarantined events | 0 |
| Relay failover after the leader died | 1.1 s, 0.5 s, 1.0 s |
| Time to drain after the load | 14 s |

<details><summary>All reconciliation checks</summary>

| Check | Result | Detail |
|---|---|---|
| `check_sql` | pass | 0 violations |
| `all_ops_started` | pass | 10000 of 10000 logged, k6 dropped 0 iterations |
| `k6_completed` | pass | k6 exit code 0 |
| `every_op_has_one_transfer` | pass | 10000 known, 0 mismatched, 0 unexpected outcomes |
| `unknown_ops` | pass | 0 unknown, 0 with rows, 0 with multiple rows |
| `key_reuse_rejected` | pass | 100 reuses, 0 without 409, 0 missing or wrong stored amount |
| `nothing_else_posted` | pass | 0 unlogged non-seed transfers |
| `seed_complete` | pass | 1000 of 1000 seed transfers |
| `outbox_drained` | pass | 0 unpublished, 0 failed |
| `kafka_republished` | pass | 10461 records, 10446 distinct IDs, 15 republished |
| `kafka_complete` | pass | 10446 distinct IDs, 10446 outbox rows |
| `applied_once` | pass | 10446/10446 inbox/outbox, 20892/20892 lines/entries |
| `statement_lines_match` | pass | 0 missing in statements, 0 missing in ledger |
| `daily_totals_match` | pass | 0 of 1001 accounts differ |
| `dlt_empty` | pass | 0 DLT records |
| `faults_fired` | pass | relay 3/3, consumer 2/2, outage s 31.2/30, restarts 1/1 |

</details>

Source: [`bench/results/20261205-m2-max-chaos.json`](bench/results/20261205-m2-max-chaos.json). Apple M2 Max, 12 cores, 32 GB; Docker Desktop 29.10.1 with 12 CPUs and 7.7 GB. Everything (Postgres ×2, Kafka, the API, two relays, statement-service and k6) on that one machine.

### Latency, no faults (`make bench`)

Open-loop arrival rate, 15 s warm-up then 30 s measured, median of 3 trials. *Hot* sends 30% of transfers through one account. *Retries* are the server's own in-request retries (serialization failures, deadlocks, lock timeouts). *Commit → statement* is how long a posted transfer takes to appear in statement-service. *Dropped* counts iterations k6 could not start because all its virtual users were waiting (warm-up included), so the offered rate was not fully delivered.

How to read it: row locks never fail a transfer; under a hot account they make transfers wait in line, which shows up as p99. SERIALIZABLE does not wait in line; it aborts conflicting transactions, so the cost shows up as retries and, past three attempts, 503s that the client must retry.

| Isolation | Shape | Offered/s | Achieved/s | p50 ms | p95 ms | p99 ms | 503s | Retries per 1k | Dropped | Commit → statement p95 ms |
|---|---|---|---|---|---|---|---|---|---|---|
| row-locks | uniform | 100 | 100 | 1.9 | 3.1 | 4.1 | 0.0% | 0.0 | 0 | 59 |
| serializable | uniform | 100 | 100 | 2 | 3.3 | 4.6 | 0.0% | 0.1 | 0 | 58 |
| row-locks | uniform | 500 | 500 | 1.2 | 1.8 | 2.8 | 0.0% | 0.0 | 0 | 13 |
| serializable | uniform | 500 | 500 | 1.5 | 2 | 3 | 0.0% | 0.9 | 0 | 13 |
| row-locks | uniform | 1,000 | 1,000 | 1.4 | 2.1 | 4.6 | 0.0% | 0.0 | 107 | 13 |
| serializable | uniform | 1,000 | 1,000 | 1.5 | 2.4 | 11.1 | 0.0% | 8.1 | 0 | 13 |
| row-locks | uniform | 2,000 | 1,988 | 2.1 | 4.1 | 19.9 | 0.0% | 0.0 | 915 | 30 |
| serializable | uniform | 2,000 | 1,981 | 2.5 | 27.6 | 83.2 | 0.02% | 59.7 | 1,751 | 1,153 |
| row-locks | hot | 100 | 100 | 2 | 3.6 | 5.4 | 0.0% | 0.0 | 0 | 59 |
| serializable | hot | 100 | 100 | 2.1 | 3.5 | 4.9 | 0.0% | 0.2 | 0 | 58 |
| row-locks | hot | 500 | 500 | 1.3 | 1.8 | 3 | 0.0% | 0.0 | 0 | 14 |
| serializable | hot | 500 | 500 | 1.5 | 2.1 | 4.9 | 0.02% | 8.8 | 16 | 15 |
| row-locks | hot | 1,000 | 996 | 1.6 | 4.6 | 58.3 | 0.0% | 0.0 | 429 | 801 |
| serializable | hot | 1,000 | 997 | 1.7 | 24.4 | 77.6 | 0.8% | 101.2 | 326 | 637 |
| row-locks | hot | 2,000 | 1,937 | 63.7 | 314.2 | 466.2 | 0.0% | 0.0 | 14,390 | 1,903 |
| serializable | hot | 2,000 | 1,969 | 3.4 | 109.4 | 298.9 | 11.47% | 517.7 | 3,263 | 935 |

Source: [`bench/results/20261205-m2-max-latency.json`](bench/results/20261205-m2-max-latency.json). Apple M2 Max, 12 cores, 32 GB; Docker Desktop 29.10.1 with 12 CPUs and 7.7 GB. Everything (Postgres ×2, Kafka, the API, two relays, statement-service and k6) on that one machine.
<!-- results:end -->

## How it works

```mermaid
sequenceDiagram
    participant C as Client
    participant A as ledger-api
    participant L as ledger-db
    participant R as relay (leader)
    participant K as Kafka
    participant S as statement-service
    participant D as statements-db
    C->>A: POST /transfers + Idempotency-Key
    A->>L: BEGIN, lock both accounts in id order (FOR NO KEY UPDATE)
    A->>L: INSERT transfer ON CONFLICT (key) DO NOTHING
    A->>L: update balances, 2 journal entries, 1 outbox row, COMMIT
    A-->>C: 201 (a retry gets the same body + Idempotent-Replayed)
    R->>L: read unpublished outbox rows (no transaction held)
    R->>K: send (acks=all, idempotent producer)
    K-->>R: ack
    Note over R: crash window: Kafka has it, the outbox does not know yet
    R->>L: mark rows published
    K->>S: deliver, at least once
    S->>D: BEGIN, inbox row ON CONFLICT DO NOTHING, lines, daily totals, COMMIT
    S->>K: commit offset (after the DB commit)
```

- **ledger-api** validates, replays known keys, then posts in one transaction: transfer, two journal entries,
  balances and the outbox row. Deadlocks, serialization failures and timeouts are retried inside the request.
- **Two relays**, one leader chosen by a Postgres advisory lock. A relay that dies after Kafka acked but before it
  marked the rows sends them again: at-least-once, with the same `event_id`.
- **statement-service** applies each event in one transaction with its inbox row, so a redelivered event is skipped.
  Unusable records go to a dead-letter topic; database errors are retried until they succeed.
- Full design, failure matrix and trade-offs: [docs/DESIGN.md](docs/DESIGN.md).

## Guarantees and the tests that prove them

| Guarantee | Proven by |
|---|---|
| Two entries per posted transfer, summing to zero, checked at commit (G1); balances equal the journal (G2); no overdraft (G3) | `LedgerGuardsIT`, [`bench/check.sql`](bench/check.sql) |
| A key takes effect once: retries replay, 20 concurrent duplicates post once, a reused key gets 409, invalid requests never use a key (G4) | `IdempotencyIT` |
| No deadlock on shared accounts; the deadlock from design review is reproduced and both fixes shown | `PostingIT`, `LockOrderIT` |
| A failure mid-transaction leaves nothing behind | `PostingIT.failureMidTransactionLeavesNothing` |
| SERIALIZABLE mode is just as correct (no overdraft, no double post) | `SerializableIT` |
| Exactly one event per posted transfer, in the same transaction (G5) | `OutboxIT`, `check.sql` |
| Relay crash after the ack republishes with the same `event_id` | `OutboxCrashIT` |
| Kafka down: transfers keep posting, rows are not blamed; a poison row is quarantined and later rows flow | `OutboxIT` |
| Only one relay leads; the standby takes over within about a second | `RelayLeaderIT` |
| A redelivered event is applied once, after a crash on either side of the consumer's DB commit (G6) | `InboxIT` |
| Database errors are retried, never dead-lettered; unusable records go to the DLT and the partition keeps flowing | `ConsumerIT`, `DeadLetterIT` |
| Both services agree on the event format | [`contracts/transfer-posted.v1.json`](contracts/transfer-posted.v1.json) |
| End to end: relay killed in the crash window, statements still match the ledger | [`scripts/relay-crash-demo.sh`](scripts/relay-crash-demo.sh), runs in CI |
| All of the above at once, under load | `make chaos` (results above) |

## Reproduce

Needs JDK 25, Docker and Python 3. Everything else runs in containers.

```sh
make test     # unit + integration tests for both services (Testcontainers)
make demo     # the relay crash demo, about 2 minutes
make chaos    # correctness under faults, about 5 minutes, writes bench/results/*-chaos.json
make bench    # latency: row locks vs SERIALIZABLE, about an hour, writes bench/results/*-latency.json
make readme   # re-renders the Results section from the newest results files
make monitor  # Prometheus on :9090, Grafana dashboard on :3000 (after make up)
make down     # stop everything and delete the data
```

`make chaos`, `make bench` and `make demo` reset the local Compose stack.

## Design decisions

- **Lock accounts first, with `FOR NO KEY UPDATE`.** The first design inserted the transfer first. Its foreign-key
  check takes `KEY SHARE` on both accounts, and upgrading to `FOR UPDATE` deadlocked two transfers sharing an account,
  whatever the lock order. `LockOrderIT` reproduces it.
- **Transactional outbox plus consumer inbox**, not Kafka transactions. Kafka's exactly-once covers Kafka to Kafka;
  the two edges here are Postgres to Kafka and Kafka to Postgres.
- **Transient vs permanent, on both sides.** The relay does not blame a row for a broker outage (Kafka's
  `RetriableException`), and the consumer retries database errors forever instead of dead-lettering valid events.
- **Row locks vs SERIALIZABLE**, both implemented behind `ledger.posting.isolation` and measured above.
- **Leader election with an advisory lock** for the relay. It saves duplicate work; correctness never depends on it.
- **Separate databases**, so the statement read model can lag or fail without touching ledger locks.

## Left out on purpose

- Authentication, a UI, currency conversion and real payment rails.
- A 3-broker Kafka cluster. Compose runs one broker, so in this setup an acked record lives on one disk; production
  settings are replication factor 3 and `min.insync.replicas=2` (DESIGN.md section 5).
- The read-model hot row: with one hot account, every event updates the same `daily_totals` row, so statements
  lag under that load (see the Commit → statement column). One counter row per partition would remove it.
- Follow-ups: structured logs with `transfer_id`/`event_id`, a dead-letter replay tool, an outbox repair command,
  idempotency-key retention and per-client scoping, UUIDv7 ids, and relay scale-out with `SKIP LOCKED` leases.

## Running the services by hand

```sh
docker compose up -d --wait
cd ledger-service && ./mvnw -q -DskipTests package && cd ..
cd statement-service && ./mvnw -q -DskipTests package && cd ..
java -jar ledger-service/target/ledger-service-0.0.1-SNAPSHOT.jar
java -jar ledger-service/target/ledger-service-0.0.1-SNAPSHOT.jar --spring.profiles.active=relay
java -jar statement-service/target/statement-service-0.0.1-SNAPSHOT.jar
```

Each `java -jar` in its own terminal: the API on 8080, statement-service on 8081, the relay on 8082 (health and
metrics only). Or `make up` to run all of it, with two relays, in Docker.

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
