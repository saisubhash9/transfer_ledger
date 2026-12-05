-- statement-service's own database: a read model built from ledger.transfer-posted.v1 events.

-- One row per applied event. Inserted in the same transaction as the projection, so "applied"
-- and "recorded as applied" can never disagree. This is what makes redelivery harmless.
CREATE TABLE inbox (
  event_id   uuid PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX inbox_applied_at ON inbox (applied_at);

CREATE TABLE statement_lines (
  entry_id            bigint PRIMARY KEY,           -- the ledger's journal entry id
  account_id          uuid NOT NULL,
  transfer_id         uuid NOT NULL,
  amount_minor        bigint NOT NULL,
  balance_after_minor bigint NOT NULL,
  posted_at           timestamptz NOT NULL,
  applied_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX statement_lines_account ON statement_lines (account_id, entry_id);

-- Running counters. Adding twice is wrong, and nothing here can detect it: only the inbox prevents it.
CREATE TABLE daily_totals (
  account_id    uuid NOT NULL,
  day           date NOT NULL,                      -- the UTC day of posted_at
  debits_minor  bigint NOT NULL,
  credits_minor bigint NOT NULL,
  entry_count   int NOT NULL,
  PRIMARY KEY (account_id, day)
);
