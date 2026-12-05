-- Transactional outbox (DESIGN.md section 5). The posting transaction inserts one row per posted
-- transfer, so the event exists exactly when the transfer does. The relay publishes rows to Kafka
-- later and marks them. Rows are kept for audit; there is no cleanup in v1.
CREATE TABLE outbox (
  id           bigserial PRIMARY KEY,
  event_id     uuid NOT NULL UNIQUE,
  event_type   text NOT NULL,
  aggregate_id uuid NOT NULL REFERENCES transfers (id),
  payload      jsonb NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz,
  attempts     int NOT NULL DEFAULT 0,        -- permanent send failures only; broker outages do not count
  failed_at    timestamptz,                   -- quarantined after 10 permanent failures; the relay skips it
  last_error   text,
  UNIQUE (aggregate_id, event_type)           -- G5: one event of each type per transfer
);

-- The relay's poll reads only this small index, however large the table grows.
CREATE INDEX outbox_pending ON outbox (id) WHERE published_at IS NULL AND failed_at IS NULL;

-- For the outbox_failed metric, which is read on every scrape.
CREATE INDEX outbox_failed ON outbox (id) WHERE failed_at IS NOT NULL;
