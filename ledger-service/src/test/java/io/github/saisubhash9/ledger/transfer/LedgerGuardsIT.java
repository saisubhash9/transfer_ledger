package io.github.saisubhash9.ledger.transfer;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;

import javax.sql.DataSource;

import io.github.saisubhash9.ledger.support.IntegrationTest;
import io.github.saisubhash9.ledger.support.LedgerApi;
import io.github.saisubhash9.ledger.support.LedgerChecks;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * The database rejects a broken ledger even if the Java code has a bug (V2__ledger_guards.sql).
 * Each test writes bad rows straight through JDBC, the way a buggy code path would.
 */
class LedgerGuardsIT extends IntegrationTest {

	@Autowired
	private DataSource dataSource;

	@Autowired
	private TransactionTemplate tx;

	@Test
	void postedTransferWithOneEntryFailsAtCommit() throws SQLException {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		UUID transfer = UUID.randomUUID();

		SQLException error = commitFails(
				insertTransfer(transfer, from, to, 500, "posted"),
				"INSERT INTO journal_entries (transfer_id, account_id, amount_minor, balance_after_minor) "
						+ "VALUES ('" + transfer + "', '" + from + "', -500, 9500)");

		assertThat(error.getSQLState()).isEqualTo("23514"); // check_violation, raised by the deferred trigger
		assertThat(error.getMessage()).contains("do not balance");
	}

	@Test
	void entriesThatDoNotMatchTheTransferFailAtCommit() throws SQLException {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		UUID transfer = UUID.randomUUID();

		// Two entries that sum to zero, but for the wrong amount.
		SQLException error = commitFails(
				insertTransfer(transfer, from, to, 500, "posted"),
				entry(transfer, from, -400, 9600),
				entry(transfer, to, 400, 400));

		assertThat(error.getSQLState()).isEqualTo("23514");
	}

	@Test
	void rejectedTransferWithEntriesFailsAtCommit() throws SQLException {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		UUID transfer = UUID.randomUUID();

		SQLException error = commitFails(
				insertTransfer(transfer, from, to, 500, "rejected"),
				entry(transfer, from, -500, 9500),
				entry(transfer, to, 500, 500));

		assertThat(error.getMessage()).contains("is rejected but has 2 entries");
	}

	@Test
	void journalAndTransfersAreAppendOnly() throws SQLException {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		String id = api.transfer(LedgerApi.newKey(), from, to, 500, "USD").expectStatus(201).json().get("id").asString();

		assertThat(statementFails("UPDATE journal_entries SET amount_minor = 1 WHERE transfer_id = '" + id + "'")
			.getSQLState()).isEqualTo("23001");
		assertThat(statementFails("DELETE FROM transfers WHERE id = '" + id + "'").getSQLState()).isEqualTo("23001");
	}

	/** check.sql must not pass vacuously: a balance one cent off the journal has to show up. */
	@Test
	void checkSqlReportsABalanceThatDriftedFromTheJournal() {
		UUID customer = fundedCustomer(1_000);

		List<String> violations = tx.execute(status -> {
			jdbc.sql("UPDATE accounts SET balance_minor = balance_minor + 1 WHERE id = :id")
				.param("id", customer)
				.update();
			status.setRollbackOnly();
			return LedgerChecks.violations(jdbc);
		});

		assertThat(violations).contains("G2 balance differs from the sum of its entries: " + customer)
			.contains("G1 balances do not sum to zero in USD: 1");
		assertThat(LedgerChecks.violations(jdbc)).isEmpty();
	}

	@Test
	void customerBalanceCannotGoNegative() throws SQLException {
		UUID customer = fundedCustomer(100);

		SQLException error = statementFails(
				"UPDATE accounts SET balance_minor = -1 WHERE id = '" + customer + "'");

		assertThat(error.getSQLState()).isEqualTo("23514");
		assertThat(error.getMessage()).contains("no_overdraft");
	}

	private static String insertTransfer(UUID id, UUID from, UUID to, long amount, String status) {
		String reason = status.equals("rejected") ? "'insufficient_funds'" : "NULL";
		return "INSERT INTO transfers (id, idempotency_key, request_hash, from_account_id, to_account_id, "
				+ "amount_minor, currency, status, reject_reason) VALUES ('" + id + "', 'guard-" + id
				+ "', '\\x00', '" + from + "', '" + to + "', " + amount + ", 'USD', '" + status + "', " + reason + ")";
	}

	private static String entry(UUID transfer, UUID account, long amount, long balanceAfter) {
		return "INSERT INTO journal_entries (transfer_id, account_id, amount_minor, balance_after_minor) VALUES ('"
				+ transfer + "', '" + account + "', " + amount + ", " + balanceAfter + ")";
	}

	/** Runs the statements in one transaction. They must all succeed, and the COMMIT must fail. */
	private SQLException commitFails(String... statements) throws SQLException {
		try (Connection connection = dataSource.getConnection()) {
			connection.setAutoCommit(false);
			try (Statement statement = connection.createStatement()) {
				for (String sql : statements) {
					statement.execute(sql);
				}
			}
			SQLException error = catchThrowableOfType(SQLException.class, connection::commit);
			connection.rollback();
			connection.setAutoCommit(true);
			assertThat((Throwable) error).as("commit should have failed").isNotNull();
			return error;
		}
	}

	private SQLException statementFails(String sql) throws SQLException {
		try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
			SQLException error = catchThrowableOfType(SQLException.class, () -> statement.execute(sql));
			assertThat((Throwable) error).as(sql + " should have failed").isNotNull();
			return error;
		}
	}
}
