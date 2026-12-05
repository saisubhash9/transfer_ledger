package io.github.saisubhash9.ledger.transfer;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.TransactionSystemException;

import static org.assertj.core.api.Assertions.assertThat;

class RetryableErrorsTest {

	@ParameterizedTest
	@CsvSource({
		"40P01, deadlock",
		"40001, serialization",
		"55P03, lock_timeout",
		"57014, statement_timeout",
		"08006, connection",
		"57P01, connection",
	})
	void retriesErrorsThatRolledBackCleanly(String sqlState, String reason) {
		var error = new PessimisticLockingFailureException("wrapped", new SQLException("db", sqlState));
		assertThat(RetryableErrors.reason(error)).contains(reason);
	}

	@ParameterizedTest
	@CsvSource({
		"23505", // unique violation
		"23514", // check violation
		"P0001", // raised by a trigger
		"22003", // numeric value out of range
	})
	void doesNotRetryOtherErrors(String sqlState) {
		var error = new PessimisticLockingFailureException("wrapped", new SQLException("db", sqlState));
		assertThat(RetryableErrors.reason(error)).isEmpty();
	}

	@Test
	void findsTheStateBehindAFailedCommit() {
		var error = new TransactionSystemException("commit failed", new SQLException("gone", "08006"));
		assertThat(RetryableErrors.reason(error)).contains("connection");
	}

	@Test
	void retriesAnExhaustedPool() {
		var timeout = new SQLTransientConnectionException("pool timed out");
		assertThat(RetryableErrors.reason(new CannotGetJdbcConnectionException("no connection", timeout)))
			.contains("connection");
	}
}
