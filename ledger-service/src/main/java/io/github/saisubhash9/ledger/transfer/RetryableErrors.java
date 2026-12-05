package io.github.saisubhash9.ledger.transfer;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.Optional;

import org.springframework.jdbc.CannotGetJdbcConnectionException;

/**
 * Decides whether a failed posting attempt can be run again from the start. Every case here
 * rolled the transaction back, so a retry with the same idempotency key cannot double-post.
 */
final class RetryableErrors {

	private RetryableErrors() {
	}

	/** A short reason for the metric tag, or empty if the error must reach the client. */
	static Optional<String> reason(Throwable error) {
		for (Throwable t = error; t != null; t = t.getCause()) {
			if (t instanceof SQLTransientConnectionException) {
				return Optional.of("connection");
			}
			if (t instanceof SQLException sql && sql.getSQLState() != null) {
				return reasonFor(sql.getSQLState());
			}
		}
		if (error instanceof CannotGetJdbcConnectionException) {
			return Optional.of("connection");
		}
		return Optional.empty();
	}

	static Optional<String> reasonFor(String sqlState) {
		if (sqlState.equals("40P01")) {
			return Optional.of("deadlock");
		}
		// SERIALIZABLE mode: Postgres aborted this transaction to keep the schedule serializable.
		if (sqlState.equals("40001")) {
			return Optional.of("serialization");
		}
		if (sqlState.equals("55P03")) {
			return Optional.of("lock_timeout");
		}
		// lock_timeout limits each lock wait. Under heavy contention one statement can wait several
		// times, so statement_timeout fires first. Postgres cancelled it and rolled back: safe to retry.
		if (sqlState.equals("57014")) {
			return Optional.of("statement_timeout");
		}
		// 08xxx: connection lost. 57P01: the server is shutting down (a database restart).
		if (sqlState.startsWith("08") || sqlState.equals("57P01")) {
			return Optional.of("connection");
		}
		return Optional.empty();
	}
}
