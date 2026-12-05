-- Ledger tables. Money is bigint minor units (cents). There are no floating-point amounts.

CREATE TABLE accounts (
  id            uuid PRIMARY KEY,
  kind          text NOT NULL CHECK (kind IN ('customer', 'external')),
  currency      char(3) NOT NULL,
  balance_minor bigint NOT NULL DEFAULT 0,
  created_at    timestamptz NOT NULL DEFAULT now(),
  -- G3 backstop. The posting code checks funds under the row lock first.
  CONSTRAINT no_overdraft CHECK (kind = 'external' OR balance_minor >= 0)
);

CREATE TABLE transfers (
  id              uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 8 AND 128),
  request_hash    bytea NOT NULL,                  -- SHA-256 of from|to|amount|currency
  from_account_id uuid NOT NULL REFERENCES accounts (id),
  to_account_id   uuid NOT NULL REFERENCES accounts (id),
  amount_minor    bigint NOT NULL CHECK (amount_minor > 0),
  currency        char(3) NOT NULL,
  status          text NOT NULL CHECK (status IN ('posted', 'rejected')),
  reject_reason   text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  CHECK (from_account_id <> to_account_id),
  CHECK ((status = 'rejected') = (reject_reason IS NOT NULL))
);

CREATE TABLE journal_entries (
  id                  bigserial PRIMARY KEY,
  transfer_id         uuid NOT NULL REFERENCES transfers (id),
  account_id          uuid NOT NULL REFERENCES accounts (id),
  amount_minor        bigint NOT NULL CHECK (amount_minor <> 0),  -- negative = debit
  balance_after_minor bigint NOT NULL
);

CREATE INDEX journal_entries_account_idx  ON journal_entries (account_id, id);
CREATE INDEX journal_entries_transfer_idx ON journal_entries (transfer_id);
