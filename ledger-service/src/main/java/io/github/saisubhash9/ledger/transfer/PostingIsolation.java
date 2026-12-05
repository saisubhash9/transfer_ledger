package io.github.saisubhash9.ledger.transfer;

import org.springframework.transaction.TransactionDefinition;

/**
 * How the posting transaction keeps concurrent transfers from corrupting balances. Chosen with
 * {@code ledger.posting.isolation}. Both are correct; the benchmark compares what they cost.
 */
public enum PostingIsolation {

	/**
	 * READ COMMITTED plus explicit row locks ({@code FOR NO KEY UPDATE}, in id order). Transfers on
	 * the same account wait in line. Nothing is aborted except by lock_timeout. The default.
	 */
	ROW_LOCKS(TransactionDefinition.ISOLATION_READ_COMMITTED, " FOR NO KEY UPDATE"),

	/**
	 * SERIALIZABLE with no explicit locks. Postgres detects conflicting transactions and aborts all
	 * but one with SQLSTATE 40001, and the service retries them. No waiting in line, but under
	 * contention much of the work is thrown away and redone.
	 */
	SERIALIZABLE(TransactionDefinition.ISOLATION_SERIALIZABLE, "");

	final int isolationLevel;
	final String lockClause;

	PostingIsolation(int isolationLevel, String lockClause) {
		this.isolationLevel = isolationLevel;
		this.lockClause = lockClause;
	}

	/** Accepts the property spelling: row-locks or serializable. */
	static PostingIsolation parse(String value) {
		return valueOf(value.trim().toUpperCase().replace('-', '_'));
	}

	String tag() {
		return name().toLowerCase().replace('_', '-');
	}
}
