# transfer-ledger: design

A double-entry ledger that records money transfers exactly once, even when clients retry, Kafka delivers a message twice, or a process dies partway through. Every posted transfer reaches Kafka through a transactional outbox, and a separate service builds account statements from those events.

The project exists to show the failure handling, not the features. The headline is a reproducible run: thousands of transfers, a share of them retried or sent twice at the same time, and processes killed at exactly the worst moments. Afterwards an invariant checker reports zero balance errors and zero duplicate effects.

Revision 2 (2026-12-02) folds in a design review. Section 12 lists what changed and why.

## 1. Guarantees

| # | Guarantee | Enforced by |
|---|---|---|
| G1 | **Conservation.** A posted transfer has exactly two journal entries, for its own accounts and amount, summing to zero. A rejected transfer has none. Money enters and leaves only through `external` accounts. | Both entries are written in the posting transaction. A deferred constraint trigger checks each transfer at commit. Re-checked by `check.sql`. |
| G2 | **Balances match the journal.** `accounts.balance_minor` equals the sum of that account's entries. | Only the posting path writes either one, in the same transaction. Checked by `check.sql`, which can't be enforced cheaply at every commit. |
| G3 | **No overdraft** on customer accounts. | Funds check under the row lock. `CHECK` constraint as the backstop. |
| G4 | **Idempotent requests.** A valid request with an `Idempotency-Key` takes effect at most once. A replay returns the same response. The same key with a different body gets 409. Invalid requests never consume a key. | Validation before the transaction, a unique key, and a request hash. |
| G5 | **One event per posted transfer, written atomically.** A posted transfer has exactly one outbox row, and a rolled-back transfer has none. | The outbox row is in the posting transaction, with `UNIQUE (aggregate_id, event_type)`. |
| G6 | **Each event is applied once downstream**, though it may be delivered more than once. | At-least-once relay, plus the consumer's inbox table in the same DB transaction as the projection, with offsets committed after it. Assumes the broker keeps acked records (section 5). |
| G7 | **Statements converge on the ledger** once lag is zero and the dead-letter topic is empty. | Reconciliation compares every `(entry_id, amount, balance_after)` in both directions. |

Non-goals: currency conversion, authentication, a UI, sharding, multi-region, real payment rails.

## 2. Architecture

```
client ── POST /transfers (Idempotency-Key) ──▶ ledger-api ──▶ ledger-db (PostgreSQL)
                                                   one transaction: transfer + 2 entries + balances + outbox row
                                                                     │
                                          ledger-relay ×2 (same codebase, relay profile, one leader)
                                          read batch → send → mark acked rows
                                                                     ▼
                                                 Kafka  ledger.transfer-posted.v1  (key = transfer id)
                                                                     │ at-least-once
                                                                     ▼
                                    statement-service ──▶ statements-db (PostgreSQL)
                                    inbox + projection, one transaction per record     GET /accounts/{id}/statement
```

- **Three processes from two codebases.** `ledger-api` and `ledger-relay` are the same Spring Boot app started with different profiles. That way a relay crash, which is injected on purpose, never takes the API down with it.
- **Two databases.** The statement feed is a read model that can lag or fail without blocking transfers, so its writes don't compete with ledger locks. Nothing else is split out.

**Stack:** Java 25, Spring Boot 4.2, Spring JDBC (`JdbcClient` with hand-written SQL), Flyway, PostgreSQL 17, Kafka 4 (KRaft), Spring for Apache Kafka, Micrometer/Prometheus, JUnit 5, Testcontainers, k6, Docker Compose, GitHub Actions.

## 3. Data model

```sql
-- ledger-db
CREATE TABLE accounts (
  id            uuid PRIMARY KEY,
  kind          text NOT NULL CHECK (kind IN ('customer', 'external')),
  currency      char(3) NOT NULL,
  balance_minor bigint NOT NULL DEFAULT 0,
  created_at    timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT no_overdraft CHECK (kind = 'external' OR balance_minor >= 0)
);

CREATE TABLE transfers (
  id              uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 8 AND 128),
  request_hash    bytea NOT NULL,                 -- SHA-256 of from|to|amount|currency
  from_account_id uuid NOT NULL REFERENCES accounts(id),
  to_account_id   uuid NOT NULL REFERENCES accounts(id),
  amount_minor    bigint NOT NULL CHECK (amount_minor > 0),
  currency        char(3) NOT NULL,
  status          text NOT NULL CHECK (status IN ('posted', 'rejected')),
  reject_reason   text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  CHECK (from_account_id <> to_account_id)
);

CREATE TABLE journal_entries (
  id                  bigserial PRIMARY KEY,
  transfer_id         uuid NOT NULL REFERENCES transfers(id),
  account_id          uuid NOT NULL REFERENCES accounts(id),
  amount_minor        bigint NOT NULL CHECK (amount_minor <> 0),   -- negative = debit
  balance_after_minor bigint NOT NULL
);
CREATE INDEX ON journal_entries (account_id, id);
CREATE INDEX ON journal_entries (transfer_id);
-- G1 at commit: DEFERRABLE INITIALLY DEFERRED constraint trigger on journal_entries and transfers.
-- For each touched transfer: posted → exactly 2 entries, summing to 0, on its from/to accounts, ±amount;
-- rejected → 0 entries.

CREATE TABLE outbox (
  id           bigserial PRIMARY KEY,
  event_id     uuid NOT NULL UNIQUE,
  event_type   text NOT NULL,
  aggregate_id uuid NOT NULL REFERENCES transfers(id),
  payload      jsonb NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz,
  attempts     int NOT NULL DEFAULT 0,
  failed_at    timestamptz,                      -- set after repeated send failures; skipped until repaired
  UNIQUE (aggregate_id, event_type)
);
CREATE INDEX outbox_pending ON outbox (id) WHERE published_at IS NULL AND failed_at IS NULL;
```

```sql
-- statements-db
CREATE TABLE inbox (event_id uuid PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE statement_lines (
  entry_id bigint PRIMARY KEY, account_id uuid NOT NULL, transfer_id uuid NOT NULL,
  amount_minor bigint NOT NULL, balance_after_minor bigint NOT NULL,
  posted_at timestamptz NOT NULL, applied_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE daily_totals (                      -- running counters: NOT idempotent on their own
  account_id uuid, day date,                     -- day = (posted_at AT TIME ZONE 'UTC')::date
  debits_minor bigint NOT NULL, credits_minor bigint NOT NULL, entry_count int NOT NULL,
  PRIMARY KEY (account_id, day));
```

Money is `bigint` minor units (cents) in the database and `long` in Java. There are no floating-point amounts anywhere.

## 4. Posting a transfer

```
0. Validate in Java, outside any transaction, and answer 400 on failure. A rejected request consumes no key.
   Key 8–128 chars; amount > 0 and under the per-transfer limit; from ≠ to; currency is ISO-4217.
1. Fast path: SELECT transfer by idempotency_key.
   Found → same request_hash: replay; different: 409. Done.
2. BEGIN (READ COMMITTED; SET LOCAL lock_timeout = '2s', statement_timeout = '5s')
   a. SELECT id, kind, currency, balance_minor FROM accounts
        WHERE id IN (:from, :to) ORDER BY id FOR NO KEY UPDATE
      Fewer than 2 rows → ROLLBACK, 404. Currency mismatch → ROLLBACK, 422. No key consumed.
   b. Decide the outcome under the locks: funds short on a customer account → status 'rejected'.
   c. INSERT INTO transfers (..., status) ON CONFLICT (idempotency_key) DO NOTHING RETURNING id
      No row → a duplicate committed while we waited. ROLLBACK, then step 1 (replay or 409).
      The row is inserted with its final status, so transfers are never updated (append-only).
      Rejected → COMMIT, 422. A rejection is the final answer for that key: a retry gets the same
      422, even after funding.
   d. UPDATE both balances (RETURNING the new values); INSERT 2 journal entries with balance_after;
      INSERT the outbox row (phase 2). COMMIT, 201.
3. 40P01 (deadlock), 55P03 (lock timeout), 57014 (statement timeout) or a lost connection → ROLLBACK,
   then retry the whole thing from step 1 with the same key: up to 3 tries with jittered backoff,
   then 503. The key stays unclaimed, so the client can retry with it.
```

- **Why lock the accounts before inserting the transfer.** Inserting a row that references `accounts` takes a `FOR KEY SHARE` lock on those rows, for the foreign key. `FOR UPDATE` conflicts with `FOR KEY SHARE`. In revision 1, which claimed the key first and then locked with `FOR UPDATE`, two transfers sharing an account each held the key-share lock and waited to upgrade, a deadlock regardless of id order. Locking first, with `FOR NO KEY UPDATE`, avoids it twice over:
  - `NO KEY UPDATE` does not conflict with other transactions' key-share locks;
  - this transaction already holds the stronger lock when its own inserts check the foreign keys.

  `LockOrderIT` reproduces the revision-1 deadlock with `FOR UPDATE` and shows both fixes avoid it. `PostingIT.sharedAccountsDoNotDeadlock` runs 240 concurrent transfers over shared accounts and requires zero deadlock retries.
- **Hot accounts.** Every transfer touching one account queues on its row lock. `lock_timeout` turns a long queue into a fast 503 that the client retries, instead of an exhausted connection pool. Hot-account throughput is measured, not hidden.
- **Replays rebuild the response from immutable rows** (the transfer plus its entries), with the header `Idempotent-Replayed: true`. Keys are kept as long as the transfer row. Retention and per-client key scoping are noted as production follow-ups.
- **Seeding** goes through this same path: transfers from an external account, never direct balance inserts.

### Event payload (`ledger.transfer-posted.v1`, key = transfer id)

```json
{ "event_id": "…", "schema_version": 1, "transfer_id": "…", "posted_at": "…",
  "amount_minor": 2500, "currency": "USD",
  "entries": [ { "entry_id": 101, "account_id": "…", "amount_minor": -2500, "balance_after_minor": 7500 },
               { "entry_id": 102, "account_id": "…", "amount_minor":  2500, "balance_after_minor": 12500 } ] }
```

Consumers ignore unknown fields. A breaking change gets a new topic version.

## 5. Outbox relay (`ledger-relay`, one instance)

```
loop:
  rows = SELECT id, event_id, aggregate_id, payload FROM outbox
           WHERE published_at IS NULL AND failed_at IS NULL ORDER BY id LIMIT 100   -- no transaction held
  send all (producer: acks=all, enable.idempotence=true, max.in.flight=5, max.block.ms=5s, delivery.timeout.ms=30s)
    (stop sending the rest of the batch at the first retriable failure: the broker is unreachable)
  for each send result:
    ok                 → acked += id
    retriable failure  → nothing counted (an outage is not the row's fault); back off
    permanent failure  → UPDATE outbox SET attempts = attempts + 1, last_error = …,
                           failed_at = CASE WHEN attempts + 1 >= 10 THEN now() END WHERE id = :id
  [fault hook relay-after-ack fires here]
  UPDATE outbox SET published_at = now() WHERE id IN (:acked)            -- one short autocommit
  sleep 50 ms if the batch was empty; back off exponentially while Kafka is unreachable
```

- **No database transaction is held while waiting on Kafka,** so a slow broker can't pin connections, hold locks, or stall vacuum.
- **The crash window.** If the relay dies after Kafka acked a record but before `published_at` was written, it sends the row again on restart, with the same `event_id`. The producer's idempotence can't catch this, because the restart makes a fresh send. The consumer's inbox does. This is the window the fault hook targets.
- **One bad row can't block the rest.** After 10 failures a row gets `failed_at` and is skipped. `outbox_failed` is a metric. A repair command resets it, and a non-empty failed set counts as drift.
- **Two instances, one leader.** Both relays run; only the holder of a Postgres session-level advisory lock (`pg_try_advisory_lock`, on a dedicated connection outside the pool) publishes. If the leader dies, its session ends and Postgres frees the lock; the standby polls every second and takes over. `idle_session_timeout = 60s` on that connection (longer than one batch can wait on Kafka) covers a leader that hangs without its connection closing. Leadership is an efficiency guard, not a correctness one: during a brief overlap two relays may both publish a row, which is just another at-least-once duplicate for the inbox. Scaling *out* (several relays publishing at once) would need claim leases with `SKIP LOCKED`, and is not needed at this volume.
- **Kafka durability assumption.** G6 holds only if acked records survive. Compose runs one broker for development, so the README is explicit about that. The production setting is `replication.factor=3`, `min.insync.replicas=2`, unclean leader election off. A 3-broker Compose file with a broker kill is a stretch goal.
- **Why not Kafka transactions, or CDC?** Kafka's exactly-once covers Kafka→Kafka, so the DB→Kafka edge still needs the outbox and the Kafka→DB edge still needs the inbox. CDC (Debezium) gives lower latency for more infrastructure. Comparing it is a stretch goal.
- **No cleanup in v1.** Rows stay for audit. In production: delete published rows older than the recovery horizon, in batches. Past that horizon, rebuild the projection from the journal (section 6).

## 6. statement-service (consumer)

- **Listener setup:** a synchronous record listener, `enable.auto.commit=false`, `AckMode.RECORD`. Values are read with a plain `StringDeserializer`, which cannot fail, and parsed in the listener. So a malformed record always reaches the error handler instead of stalling `poll()`. (This replaces `ErrorHandlingDeserializer`, which solves the same problem with more configuration.)
- **Per record, one DB transaction:**

  ```
  INSERT INTO inbox (event_id) ON CONFLICT DO NOTHING   → 0 rows: already applied. Commit and ack.
  INSERT the statement_lines (entry_id primary key)
  UPSERT daily_totals += …                              → why the inbox is necessary
  COMMIT, then the container commits the offset
  ```

- **Two crash windows, both tested.**
  - Before the DB commit: nothing was applied, and the record is redelivered.
  - After the DB commit but before the offset commit: the record is redelivered and the inbox skips it.
- **Two kinds of error.**
  - **Transient** (DB unreachable, timeouts): retried with exponential backoff and no limit. The offset does not move, and the consumer pauses instead of skipping.
  - **Permanent** (deserialization, schema or validation failure): sent to `ledger.transfer-posted.v1.DLT` only after the DLT send is confirmed, then skipped. A non-empty DLT is drift. A replay tool (re-publish DLT records after a fix, keeping their `event_id`) is a follow-up.
- **Ordering.** Lines are keyed by `entry_id`. One account's entry ids increase in commit order, because its row lock serializes posting. Counters add up the same in any order. While lag is non-zero, a statement can briefly miss an earlier entry, so it is eventually consistent. `GET /accounts/{id}/statement?afterEntryId=&limit=` returns lines by `entry_id` (keyset pagination) and `asOf`, the time of the newest applied event. `GET /accounts/{id}/daily-totals` returns the counters. Strict per-account order would need per-account events keyed by account id.
- **Rebuild.** Truncate `inbox`, `statement_lines` and `daily_totals` together, then reset the consumer group's offsets to the beginning.

## 7. Failure matrix

| # | Failure | What happens | Covered by |
|---|---|---|---|
| F1 | Client times out after commit and retries | Fast-path replay, applied once | `IdempotencyIT.retryAfterCommitReplays` |
| F2 | The same request sent twice concurrently | One posts. The other waits on the account lock, then replays | `IdempotencyIT.concurrentDuplicatesPostOnce` (20 threads, 1 key) |
| F3 | Same key, different body | 409. Nothing posted | `IdempotencyIT.keyReusedWithDifferentBodyIsRejected` |
| F4 | Invalid input, or an unknown account | 400 or 404. Key not consumed. A later valid request with that key posts | `IdempotencyIT.invalidRequestsDoNotConsumeTheKey` |
| F5 | Crash inside the posting transaction | Full rollback. The retry posts | `PostingIT.failureMidTransactionLeavesNothing` |
| F6 | Concurrent transfers sharing an account (A→B, B→A, A→C) | No deadlock | `PostingIT.sharedAccountsDoNotDeadlock`, `LockOrderIT` (forced interleaving) |
| F7 | Relay dies after the Kafka ack, before marking | Republished with the same `event_id`. The inbox skips it | `OutboxCrashIT`, `scripts/relay-crash-demo.sh` |
| F8 | Kafka unavailable | Transfers still commit. The relay backs off, then drains | `OutboxIT.brokerDownThenUp` |
| F9 | A row Kafka always rejects | Quarantined after 10 tries. The rows behind it keep flowing | `OutboxIT.poisonRowIsQuarantinedAndLaterRowsFlow` |
| F10 | Consumer dies after the DB commit, before the offset commit | Redelivered, skipped by the inbox | `InboxIT.crashAfterDbCommitIsSkippedOnRedelivery` |
| F11 | Consumer dies before the DB commit | Redelivered, applied once | `InboxIT.crashBeforeDbCommitIsAppliedOnce` |
| F12 | statements-db down for 30 s | Consumer pauses and retries. Nothing goes to the DLT | `ConsumerIT.transientDatabaseErrorIsRetriedNotDeadLettered` (a lock outage); the 30 s stop is in the chaos run |
| F13 | Malformed record | DLT after the confirmed send. The partition keeps flowing | `DeadLetterIT.unusableRecordsGoToTheDltAndThePartitionKeepsFlowing` |
| F14 | ledger-db restarts mid-load | In-flight transactions abort. Clients retry with the same key | chaos run |

**Fault hooks** are one-shot and count when they fire (`ledger.faults.fired`, `statements.faults.fired`), so a run can prove it exercised each window:
- `--ledger.fault=relay-after-ack` (or `LEDGER_FAULT=relay-after-ack`) halts the relay JVM with `Runtime.halt(137)` after the Kafka acks of its first batch, before the mark. The count lives in memory, so it fires once per process; a chaos run restarts the relay without it.
- `--statements.fault=consumer-after-commit` does the same for the consumer, after the DB commit and before the offset commit. `consumer-before-commit` fires inside the DB transaction.
- In tests the action is `throw` instead of `halt`, and each test arms the hook it needs.

The hooks are off unless set.

## 8. Measurement

Two separate runs, because latency measured during deliberate crashes isn't a latency measurement.

### Correctness run (`make chaos`): pass/fail
1. `docker compose up` with pinned images. Then seed 1,000 customer accounts through the posting path, with fixed starting balances and a fixed random seed.
2. k6 runs an open-loop arrival rate of 10,000 logical transfers.
   - Each logical transfer has one idempotency key. The client reuses it on timeouts, 5xx and resets.
   - 25% are sent a second time on purpose, a third of them at the same moment as the first. 1% reuse a key with a different body.
   - k6 writes a per-key log of every logical operation and its final outcome.
3. Faults:
   - the relay hook fires 3 times;
   - the consumer hook fires 2 times;
   - statements-db is stopped for 30 s;
   - ledger-db restarts once.
   The run fails if a hook did not fire.
4. Wait for drain, with a deadline: outbox pending = 0, consumer lag = 0.
5. `check.sql` plus the reconciler then require all of these:
   - G1–G3 hold;
   - every logical operation in the k6 log matches exactly one transfer row with the expected status, and nothing else is posted;
   - republications counted from Kafka (records grouped by `event_id`) are greater than 0, and duplicate applications are 0;
   - statement lines match journal entries exactly, in both directions;
   - DLT and failed outbox rows are 0, except the deliberate F13 record.

### Latency run (`make bench`): no faults
- Warm up for 30 s, then 3 trials at each of several fixed offered rates.
- Two traffic shapes: uniform, and one hot account on 30% of transfers.
- Reports achieved throughput, dropped iterations, p50/p95/p99 of `POST /transfers` by outcome, and p95 from commit to visible in a statement (`statement_lines.applied_at − posted_at`).
- Hardware, Docker resources and image versions are recorded in `bench/results/<date>-<machine>.json`. The README tables are generated from it.

**CI** runs unit tests and the Testcontainers integration tests on every push. Those include the deterministic crash tests F7, F10 and F11. The full chaos and bench runs are local.

## 9. Observability

`make monitor` starts Prometheus (scraping every service's `/actuator/prometheus` every 5 s) and Grafana with a provisioned dashboard (`observability/`).

- **Metrics (Micrometer, Prometheus names):**
  - `ledger_transfer_seconds` histogram, by `outcome` (posted, rejected, replayed, busy, …) and `isolation`;
  - `ledger_transfer_retries_total{reason}` (deadlock, serialization, lock_timeout, statement_timeout, connection) and `ledger_replays_total`;
  - `ledger_outbox_pending`, `ledger_outbox_oldest_age_seconds`, `ledger_outbox_failed` (gauges read from the table) and `ledger_outbox_published_total`;
  - `ledger_relay_leader{relay}` and `ledger_relay_leadership_acquired_total{relay}`;
  - `statements_applied_total`, `statements_duplicates_skipped_total`, `statements_dlt_total`, `statements_delivery_failures_total{error}`;
  - consumer lag from Kafka's client metrics (`kafka_consumer_fetch_manager_records_lag_max`), and `*_faults_fired_total{point}` so a chaos run can prove each hook fired.
- **Alerts** (`observability/alerts.yml`): outbox backlog older than 30 s, quarantined rows, no relay leader or two, consumer lag, dead letters, consumer retrying, more than 5% busy responses, posted p99 above 250 ms.
- **Logs:** plain Spring Boot logs. Structured logs carrying `transfer_id` and `event_id` are a follow-up.

## 10. Trade-offs, decided

- **Row locks (`FOR NO KEY UPDATE`) rather than SERIALIZABLE.** The behavior is predictable and the failure mode easy to explain. SERIALIZABLE needs retries on every conflict under contention. Both are implemented (`ledger.posting.isolation`), both pass the same correctness tests (`SerializableIT`), and `make bench` measures the difference; see the README.
- **A cached balance next to the journal, rather than computing it.** Reads are O(1) and the funds check runs under the lock. G2 is checked, not assumed.
- **A sticky rejection.** A 422 for insufficient funds is the final answer for that key, as payment APIs treat a decline. Retry with a new key after funding.
- **A polling outbox with one relay, rather than CDC or leased multi-relay.** It is simple and easy to own. Both alternatives are stretch goals.
- **An inbox rather than Kafka exactly-once.** The edges are DB↔Kafka, where Kafka's exactly-once doesn't reach.

## 11. Questions this design should answer in an interview

- **How do you refund a transfer?** With a compensating transfer that references the original. Rows are never updated after posting. A small `POST /transfers/{id}/reversal` is a stretch goal.
- **Why lock before insert?** See the foreign-key lock deadlock in section 4.
- **What if the relay crashes after Kafka acks?** It republishes, and the inbox dedupes.
- **What if Kafka loses an acked record?** That's the replication settings in section 5, plus rebuilding from the journal.
- **How do you scale the relay or the consumer?** Today: one leading relay plus a standby (advisory lock). Out: leases with `SKIP LOCKED`; more partitions; per-account keys if order matters.
- **What is your timeout budget?** `lock_timeout`, `statement_timeout`, the producer timeouts, and client retries.
- **How do you reconcile a live system?** Compare up to a watermark, such as events posted more than 5 minutes ago, instead of waiting for lag to be zero.
- **Key retention and scoping?** Today keys live as long as their transfer row. In production: scope them per client and set a retention window.

## 12. Changes from revision 1 (review by GPT 6.2 Sol, Grok 4.7, Gemini 4 Hydrogen)

1. **Deadlock fix.** Lock the accounts first, with `FOR NO KEY UPDATE`. Claiming the key first and then taking `FOR UPDATE` deadlocked on foreign-key `KEY SHARE` locks (all three reviewers).
2. **Retries.** They restart the whole transaction from step 1. Retrying inside the failed transaction would hit 25P02.
3. **Invalid requests** are validated before the transaction and never consume a key. The rejection semantics are stated.
4. **The relay no longer holds a transaction across Kafka sends.** It marks only acked rows, quarantines rows that keep failing, and runs as its own process.
5. **Consumer settings.** `AckMode.RECORD`, a deserializer that cannot fail, and transient errors retried without limit. Only permanent errors reach the DLT, and a non-empty DLT counts as drift.
6. **Dropped the "inbox off" demo.** The `entry_id` primary key made it roll back instead of inflating totals. The headline is now republications measured from Kafka against duplicate applications.
7. **Benchmark.**
   - The correctness and latency runs are separate.
   - Fault hooks are one-shot and their firing is verified.
   - A per-key k6 log is reconciled against rows.
   - Load is open-loop.
   - Seeding goes through the posting path.
8. **Data model.**
   - A G1 trigger, `UNIQUE (aggregate_id, event_type)` on the outbox, and `applied_at` on statement lines.
   - Daily totals bucketed by UTC day.
   - Two databases instead of one.

## 13. Changes while building phase 1 (2026-12-04)

1. **The transfer row is inserted with its final status.** The outcome is decided under the account locks, before the insert, so no row in `transfers` or `journal_entries` is ever updated. A trigger rejects any `UPDATE` or `DELETE` on both tables.
2. **Statement timeouts are retried too.** A mutation test (revision-1 lock order put back on purpose) showed that under heavy contention `statement_timeout` fires before `lock_timeout`. `lock_timeout` limits each lock wait, and `statement_timeout` limits the whole statement, which can wait more than once. The error is 57014. It used to reach the client as a 500. The transaction has already rolled back, so it is now retried like a lock timeout.
3. **Idempotency keys are 8 to 128 visible ASCII characters.** With non-ASCII keys, Java's `String.length()` (UTF-16 units) and Postgres's `length()` (characters) can disagree.

## 14. Changes while building phase 2 (2026-12-05)

1. **The relay tells outages from bad rows.** Kafka marks transient errors as `RetriableException` (timeouts, no leader). Those count nothing against the row and make the relay back off. Only non-retriable errors (for example `RecordTooLargeException`) count toward the 10-strike quarantine. Without this, a 10-poll broker outage would have quarantined every pending row.
2. **The relay stops sending at the first retriable failure in a batch.** Otherwise, with the broker down, each of 100 sends would wait `max.block.ms` (5 s) for metadata in turn.
3. **`StringDeserializer` plus parsing in the listener**, instead of `ErrorHandlingDeserializer` (section 6).
4. **The consumer treats unknown exceptions as transient.** Only `InvalidEventException` and `DataIntegrityViolationException` go to the DLT. A bug that throws something else stalls the partition (lag alerts) rather than quietly dead-lettering valid events.
5. **Topic auto-creation is off in Compose.** The relay creates `ledger.transfer-posted.v1` (3 partitions) and statement-service creates its `.DLT`, so a typo can't create a stray one-partition topic.
6. **Each service keeps its own copy of the event type.** `contracts/transfer-posted.v1.json` is the shared sample: the ledger tests that its published events have exactly those fields, and statement-service tests that it parses it, and ignores fields it does not know.
7. **Fault hooks** are configured as described in section 7, with a halt mode for real runs and a throw mode for tests.

## 15. Phase 3 and 4: proof, add-ons, and what changed (2026-12-05)

**Built:** container images and Compose profiles (`apps`, `tools`, `observability`); k6 load scripts; `bench/run_chaos.py` and `bench/reconcile.py` (section 8's correctness run); `bench/run_latency.py` (section 8's latency run); results in `bench/results/`, rendered into the README by `make readme`; Prometheus, alert rules and a Grafana dashboard; the crash demo in CI.

**Add-ons beyond the plan:**
1. **Relay failover.** Two relays and a Postgres advisory lock (section 5). The chaos run kills the *current leader* three times and measures how long the standby takes to report itself leader.
2. **Row locks vs SERIALIZABLE**, switchable with `ledger.posting.isolation`, both covered by tests and compared by the latency run. Balances are updated in id order in both modes.
3. **Runtime fault arming** (`POST /internal/faults/{point}`), only with `*.fault-admin.enabled=true`, so the chaos script crashes whichever relay leads at that moment.

**The correctness run as built** (`make chaos`):
- 1,000 accounts seeded through the API with 150,000 minor units each, low enough that some transfers are rejected.
- 10,000 logical transfers at 100/s (open loop, 600 VUs preallocated so none are dropped):
  - 74% sent once, 17% sent twice in sequence, 8% sent twice at the same instant, 1% reusing their key with a different amount;
  - every send retries 503, 5xx and network errors with the same key for about 20 s.
- Faults during the load: the relay leader halted 3 times in the ack-before-mark window, the consumer halted twice after its DB commit, statements-db stopped for at least 31 s, ledger-db restarted once.
- `reconcile.py` then runs 16 checks. The run fails on any one, including a fault that did not fire, an op k6 never started, or a topic read that does not match Kafka's offsets.

**Changes made during this phase:**
1. `idle_session_timeout` on the leader connection is 60 s, not 15 s: a batch can wait 30 s on Kafka, and a shorter timeout would drop a healthy leader mid-batch (Composer review).
2. Hikari's connection timeout is 3 s (from 30 s), so a database outage turns into quick 503s and client retries, not piled-up requests.
3. The latency run counts in-request retries only over the measured window, and resets the stack before each isolation mode, so neither runs on the other's rows (Grok review).
4. The reconciler fails when a fault fact is missing, when k6 exits non-zero, or when not every op started (Composer and Grok reviews).
5. Kafka 4.4's console consumer prints a deprecation warning to stdout for `--property`; the reconciler uses `--formatter-property`.

**Review findings rejected after checking:** k6 lowercasing response header names (the op log shows replayed responses counted, so it does not), and Prometheus keeping a dead relay's `leader=1` for five minutes (a failed scrape writes staleness markers at once).

**What the latency run found** (`bench/results/20261205-m2-max-latency.json`, README table):
1. **Row locks vs SERIALIZABLE.** With uniform traffic both are fast up to 1,000/s. At 2,000/s SERIALIZABLE's p99 is 83 ms against row locks' 20 ms, with 60 in-request retries per 1,000 requests. With 30% of traffic on one account at 2,000/s, row locks completed every transfer (0 retries, 0 busy) at a p99 of 466 ms (transfers queue on the hot row), while SERIALIZABLE retried 518 of every 1,000 requests and answered 11.5% with 503. Row locks stay the default: for money movement, waiting beats failing, and their worst case is visible as latency rather than as client errors.
2. **The hot account moves downstream.** Commit-to-statement p95 rose to 0.8–1.9 s with a hot account at 1,000–2,000/s. Every event for that account upserts the same `daily_totals (account, day)` row, so the consumer's three partition threads queue on that row lock. Fixes, not built: one counter row per partition summed at read time, or batching upserts per poll.
