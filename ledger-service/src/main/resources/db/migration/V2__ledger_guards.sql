-- Database-level guards. The posting code already does the right thing; these catch a bug in it.

-- G1, checked at COMMIT. A posted transfer has exactly two entries: -amount on its from account
-- and +amount on its to account, so they sum to zero. A rejected transfer has none.
-- DEFERRABLE INITIALLY DEFERRED moves the check to commit time, after the transfer and both
-- entries exist. A row-by-row check would fail on the first entry.
CREATE FUNCTION check_transfer_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  tid     uuid;
  t       transfers%ROWTYPE;
  n       int;
  debits  int;
  credits int;
BEGIN
  IF TG_TABLE_NAME = 'transfers' THEN
    tid := NEW.id;
  ELSE
    tid := NEW.transfer_id;
  END IF;

  SELECT * INTO t FROM transfers WHERE id = tid;

  SELECT count(*),
         count(*) FILTER (WHERE account_id = t.from_account_id AND amount_minor = -t.amount_minor),
         count(*) FILTER (WHERE account_id = t.to_account_id   AND amount_minor =  t.amount_minor)
    INTO n, debits, credits
    FROM journal_entries
   WHERE transfer_id = tid;

  IF t.status = 'posted' AND NOT (n = 2 AND debits = 1 AND credits = 1) THEN
    RAISE EXCEPTION 'transfer % is posted but its % entries do not balance', tid, n
      USING ERRCODE = 'check_violation';
  END IF;

  IF t.status = 'rejected' AND n <> 0 THEN
    RAISE EXCEPTION 'transfer % is rejected but has % entries', tid, n
      USING ERRCODE = 'check_violation';
  END IF;

  RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER transfers_balanced
  AFTER INSERT ON transfers
  DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW EXECUTE FUNCTION check_transfer_balanced();

CREATE CONSTRAINT TRIGGER journal_entries_balanced
  AFTER INSERT ON journal_entries
  DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW EXECUTE FUNCTION check_transfer_balanced();

-- The journal is append-only. A mistake is fixed with a new, compensating transfer.
CREATE FUNCTION forbid_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION '% is append-only (% refused)', TG_TABLE_NAME, TG_OP
    USING ERRCODE = 'restrict_violation';
END $$;

CREATE TRIGGER transfers_append_only
  BEFORE UPDATE OR DELETE ON transfers
  FOR EACH ROW EXECUTE FUNCTION forbid_change();

CREATE TRIGGER journal_entries_append_only
  BEFORE UPDATE OR DELETE ON journal_entries
  FOR EACH ROW EXECUTE FUNCTION forbid_change();
