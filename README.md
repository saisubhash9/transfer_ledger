# transfer_ledger

A double-entry ledger in Java and Spring Boot that posts each transfer exactly once under retries and crashes.
Design: [docs/DESIGN.md](docs/DESIGN.md). Work in progress.

## Status

| Phase | What | State |
|---|---|---|
| 0 | Repo, Maven skeleton, Compose Postgres, CI | done |
| 1 | The ledger: accounts, `POST /transfers`, idempotency, locking, DB guards | done |
| 2 | Transactional outbox, Kafka relay, statement-service | next |
| 3 | Load and chaos runs with an invariant checker | planned |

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

## Run it

Needs JDK 25 and Docker.

```sh
docker compose up -d
cd ledger-service
./mvnw spring-boot:run
```

Unit tests (`*Test`, Surefire) and integration tests (`*IT`, Failsafe, Postgres in Testcontainers):

```sh
cd ledger-service
./mvnw verify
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
