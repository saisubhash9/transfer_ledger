package io.github.saisubhash9.ledger.transfer;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import javax.sql.DataSource;

import io.github.saisubhash9.ledger.support.IntegrationTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Why the posting transaction locks accounts first, with FOR NO KEY UPDATE (DESIGN.md section 4).
 *
 * <p>Inserting a transfer checks its foreign keys, which takes a FOR KEY SHARE lock on both account
 * rows until commit. FOR UPDATE conflicts with KEY SHARE. FOR NO KEY UPDATE does not. These tests
 * drive two raw connections through a fixed interleaving: T1 moves A to B, T2 moves A to C.
 */
class LockOrderIT extends IntegrationTest {

	@Autowired
	private DataSource dataSource;

	private final ExecutorService background = Executors.newSingleThreadExecutor();
	private final List<Connection> connections = new ArrayList<>();
	/** Read up front: a connection busy in a blocked query cannot answer anything else. */
	private final Map<Connection, Integer> backendPids = new HashMap<>();
	private UUID a;
	private UUID b;
	private UUID c;

	@BeforeEach
	void accounts() {
		a = api.createAccount("customer", "USD");
		b = api.createAccount("customer", "USD");
		c = api.createAccount("customer", "USD");
	}

	@AfterEach
	void rollBackEverything() throws SQLException {
		background.shutdownNow();
		for (Connection connection : connections) {
			connection.rollback();
			connection.close();
		}
	}

	/** Revision 1: claim the key (insert) first, then lock with FOR UPDATE. Postgres must abort one. */
	@Test
	void insertThenForUpdateDeadlocks() throws Exception {
		Connection t1 = begin();
		Connection t2 = begin();
		insertTransfer(t1, a, b); // T1 holds KEY SHARE on A and B
		insertTransfer(t2, a, c); // T2 holds KEY SHARE on A and C. KEY SHARE locks do not conflict.

		Future<?> t1Lock = background.submit(() -> lock(t1, "FOR UPDATE", a, b)); // waits for T2 on A
		awaitLockWait(t1);
		SQLException t2Error = attempt(() -> lock(t2, "FOR UPDATE", a, c)); // waits for T1 on A: a cycle
		if (t2Error != null) {
			t2.rollback(); // Postgres picked T2 as the victim. Release its locks so T1 can finish.
		}
		SQLException t1Error = failureOf(t1Lock);

		// Exactly one of the two was aborted, and with the deadlock code.
		assertThat(Stream.of(t1Error, t2Error).filter(Objects::nonNull).map(SQLException::getSQLState))
			.containsExactly("40P01");
	}

	/** Same order as revision 1, but FOR NO KEY UPDATE. T1 is not blocked by T2's KEY SHARE. */
	@Test
	void insertThenForNoKeyUpdateDoesNotDeadlock() throws Exception {
		Connection t1 = begin();
		Connection t2 = begin();
		insertTransfer(t1, a, b);
		insertTransfer(t2, a, c);

		lock(t1, "FOR NO KEY UPDATE", a, b); // returns at once
		Future<?> t2Lock = background.submit(() -> lock(t2, "FOR NO KEY UPDATE", a, c));
		awaitLockWait(t2); // T2 queues behind T1 on A: an ordinary wait, not a cycle
		t1.rollback();
		assertThat((Throwable) failureOf(t2Lock)).isNull();
	}

	/** The design: lock first (FOR NO KEY UPDATE, id order), then insert. */
	@Test
	void lockThenInsertDoesNotDeadlock() throws Exception {
		Connection t1 = begin();
		Connection t2 = begin();

		lock(t1, "FOR NO KEY UPDATE", a, b);
		Future<?> t2Work = background.submit(() -> {
			lock(t2, "FOR NO KEY UPDATE", a, c);
			insertTransfer(t2, a, c);
			return null;
		});
		awaitLockWait(t2);
		insertTransfer(t1, a, b); // T1 already holds a stronger lock than the KEY SHARE its FK check needs
		t1.rollback();
		assertThat((Throwable) failureOf(t2Work)).isNull();
	}

	private Connection begin() throws SQLException {
		Connection connection = dataSource.getConnection();
		connection.setAutoCommit(false);
		connections.add(connection);
		try (var statement = connection.createStatement()) {
			// A regression should fail the test, not hang it. The deadlock check runs after 1 s.
			statement.execute("SET lock_timeout = '5s'");
		}
		backendPids.put(connection, backendPid(connection));
		return connection;
	}

	private static Void lock(Connection connection, String mode, UUID x, UUID y) throws SQLException {
		try (PreparedStatement select = connection.prepareStatement(
				"SELECT id FROM accounts WHERE id IN (?, ?) ORDER BY id " + mode)) {
			select.setObject(1, x);
			select.setObject(2, y);
			select.executeQuery().close();
		}
		return null;
	}

	/** A rejected transfer needs no journal entries, so the G1 trigger stays quiet. */
	private static void insertTransfer(Connection connection, UUID from, UUID to) throws SQLException {
		try (PreparedStatement insert = connection.prepareStatement("""
				INSERT INTO transfers (id, idempotency_key, request_hash, from_account_id, to_account_id,
				                       amount_minor, currency, status, reject_reason)
				VALUES (?, ?, '\\x00', ?, ?, 1, 'USD', 'rejected', 'lock order test')""")) {
			insert.setObject(1, UUID.randomUUID());
			insert.setString(2, "lock-test-" + UUID.randomUUID());
			insert.setObject(3, from);
			insert.setObject(4, to);
			insert.executeUpdate();
		}
	}

	/** Waits until the connection's backend is blocked on a row or transaction lock. */
	private void awaitLockWait(Connection connection) throws Exception {
		int pid = backendPids.get(connection);
		Instant deadline = Instant.now().plus(Duration.ofSeconds(5));
		while (Instant.now().isBefore(deadline)) {
			String waitType = jdbc.sql("SELECT wait_event_type FROM pg_stat_activity WHERE pid = :pid")
				.param("pid", pid)
				.query(String.class)
				.optional()
				.orElse(null);
			if ("Lock".equals(waitType)) {
				return;
			}
			Thread.sleep(20);
		}
		throw new AssertionError("backend " + pid + " never waited on a lock");
	}

	private static int backendPid(Connection connection) throws SQLException {
		try (var statement = connection.createStatement();
				var rs = statement.executeQuery("SELECT pg_backend_pid()")) {
			rs.next();
			return rs.getInt(1);
		}
	}

	private interface SqlAction {
		Object run() throws SQLException;
	}

	private static SQLException attempt(SqlAction action) {
		try {
			action.run();
			return null;
		}
		catch (SQLException e) {
			return e;
		}
	}

	private static SQLException failureOf(Future<?> future) throws Exception {
		try {
			future.get(10, TimeUnit.SECONDS);
			return null;
		}
		catch (ExecutionException e) {
			if (e.getCause() instanceof SQLException sql) {
				return sql;
			}
			throw e;
		}
	}
}
