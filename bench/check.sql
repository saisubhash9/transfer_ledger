-- Ledger invariants from docs/DESIGN.md section 1. Every row returned is a violation,
-- so a consistent ledger returns no rows.
--
--   psql postgresql://ledger:ledger@localhost:5433/ledger -f bench/check.sql
--
-- The integration tests run this same file after concurrent load (LedgerChecks.java).

WITH entry_counts AS (
  SELECT t.id,
         t.status,
         count(e.id) AS entries,
         count(e.id) FILTER (WHERE e.account_id = t.from_account_id AND e.amount_minor = -t.amount_minor) AS debits,
         count(e.id) FILTER (WHERE e.account_id = t.to_account_id   AND e.amount_minor =  t.amount_minor) AS credits
    FROM transfers t
    LEFT JOIN journal_entries e ON e.transfer_id = t.id
   GROUP BY t.id, t.status
),
account_sums AS (
  SELECT a.id, a.balance_minor, coalesce(sum(e.amount_minor), 0) AS journal_sum
    FROM accounts a
    LEFT JOIN journal_entries e ON e.account_id = a.id
   GROUP BY a.id, a.balance_minor
),
running AS (
  -- One account's entries are written under its row lock, so ids rise in commit order.
  SELECT e.id,
         e.balance_after_minor,
         sum(e.amount_minor) OVER (PARTITION BY e.account_id ORDER BY e.id) AS running_sum
    FROM journal_entries e
)
SELECT 'G1 posted transfer without exactly one matching debit and credit' AS violation, id::text AS subject
  FROM entry_counts
 WHERE status = 'posted' AND NOT (entries = 2 AND debits = 1 AND credits = 1)
UNION ALL
SELECT 'G1 rejected transfer has entries', id::text
  FROM entry_counts
 WHERE status = 'rejected' AND entries > 0
UNION ALL
SELECT 'G1 balances do not sum to zero in ' || currency, sum(balance_minor)::text
  FROM accounts
 GROUP BY currency
HAVING sum(balance_minor) <> 0
UNION ALL
SELECT 'G2 balance differs from the sum of its entries', id::text
  FROM account_sums
 WHERE balance_minor <> journal_sum
UNION ALL
SELECT 'G2 balance_after breaks the running sum', id::text
  FROM running
 WHERE balance_after_minor <> running_sum
UNION ALL
SELECT 'G3 customer account overdrawn', id::text
  FROM accounts
 WHERE kind = 'customer' AND balance_minor < 0
UNION ALL
SELECT 'transfer currency differs from an account currency', t.id::text
  FROM transfers t
  JOIN accounts f ON f.id = t.from_account_id
  JOIN accounts d ON d.id = t.to_account_id
 WHERE f.currency <> t.currency OR d.currency <> t.currency
UNION ALL
SELECT 'G5 posted transfer without exactly one TransferPosted outbox row', t.id::text
  FROM transfers t
 WHERE t.status = 'posted'
   AND (SELECT count(*) FROM outbox o WHERE o.aggregate_id = t.id AND o.event_type = 'TransferPosted') <> 1
UNION ALL
SELECT 'G5 rejected transfer has an outbox row', t.id::text
  FROM transfers t
  JOIN outbox o ON o.aggregate_id = t.id
 WHERE t.status = 'rejected'
UNION ALL
SELECT 'G5 outbox payload names a different transfer', o.id::text
  FROM outbox o
 WHERE o.event_type = 'TransferPosted' AND (o.payload ->> 'transfer_id')::uuid <> o.aggregate_id;
