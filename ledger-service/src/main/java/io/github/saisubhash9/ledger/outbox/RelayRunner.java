package io.github.saisubhash9.ledger.outbox;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.saisubhash9.ledger.fault.SimulatedCrash;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * The relay process: run the app with the {@code relay} profile. Run two for failover.
 *
 * <p>Only the leader publishes. Leadership is a Postgres session-level advisory lock, held on a
 * dedicated connection outside the pool. If the leader dies, its connection closes and Postgres
 * releases the lock. A standby polls every second, so it takes over within about a second.
 * {@code idle_session_timeout} on that connection bounds the case where the leader hangs or is cut
 * off without its connection closing: Postgres ends the idle session and frees the lock. It is 60 s,
 * longer than one batch can wait on Kafka (delivery.timeout.ms is 30 s), so a slow broker alone
 * never costs the leader its lock in the middle of a batch.
 *
 * <p>Leadership is about efficiency, not correctness. For a moment after a failover two relays can
 * both think they lead (the old one has not noticed yet). They then publish some rows twice, which
 * at-least-once delivery already allows, and the consumer's inbox absorbs. Nothing can be lost:
 * a row is only marked after Kafka acks it.
 */
@Component
@Profile("relay")
class RelayRunner implements SmartLifecycle {

	private static final Logger log = LoggerFactory.getLogger(RelayRunner.class);

	/** Any constant shared by all relays. Spells "LDGR" "RELA" in ASCII. */
	static final long LEADER_LOCK_KEY = 0x4C444752_52454C41L;

	private static final long IDLE_MS = 50;
	private static final long STANDBY_POLL_MS = 1_000;
	private static final long MAX_BACKOFF_MS = 5_000;

	private final OutboxRelay relay;
	private final JdbcConnectionDetails database;
	private final String name;
	private final AtomicInteger leader = new AtomicInteger();
	private final MeterRegistry metrics;

	private volatile boolean running;
	private Thread thread;
	private Connection leaderConnection;

	RelayRunner(OutboxRelay relay, JdbcConnectionDetails database, MeterRegistry metrics,
			@Value("${ledger.relay.name:relay}") String name) {
		this.relay = relay;
		this.database = database;
		this.name = name;
		this.metrics = metrics;
		Gauge.builder("ledger.relay.leader", leader, AtomicInteger::get)
			.description("1 while this relay holds the leader lock")
			.tag("relay", name)
			.register(metrics);
	}

	@Override
	public void start() {
		running = true;
		thread = Thread.ofPlatform().name("outbox-relay").start(this::loop);
		log.info("outbox relay {} started", name);
	}

	@Override
	public void stop() {
		running = false;
		if (thread != null) {
			thread.interrupt();
			try {
				thread.join(5_000);
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
		stepDown("stopped");
	}

	@Override
	public boolean isRunning() {
		return running;
	}

	boolean isLeader() {
		return leader.get() == 1;
	}

	private void loop() {
		long backoffMs = 0;
		while (running) {
			if (!holdsLeadership()) {
				sleep(STANDBY_POLL_MS);
				continue;
			}
			try {
				OutboxRelay.BatchResult result = relay.publishBatch();
				if (result.brokerUnavailable()) {
					backoffMs = nextBackoff(backoffMs);
					log.warn("Kafka unavailable, retrying in {} ms", backoffMs);
					sleep(backoffMs);
				}
				else {
					backoffMs = 0;
					if (result.read() == 0) {
						sleep(IDLE_MS);
					}
				}
			}
			catch (SimulatedCrash e) {
				log.warn("relay stopped: {}", e.getMessage());
				running = false;
				stepDown("simulated crash");
			}
			catch (RuntimeException e) {
				// The database is down, most likely. Nothing was marked, so nothing is lost.
				backoffMs = nextBackoff(backoffMs);
				log.warn("relay batch failed, retrying in {} ms: {}", backoffMs, e.toString());
				sleep(backoffMs);
			}
		}
	}

	/** True if this relay leads: it already did and its connection is alive, or it just won the lock. */
	private boolean holdsLeadership() {
		if (leaderConnection != null) {
			try {
				if (leaderConnection.isValid(1)) {
					return true;
				}
			}
			catch (SQLException e) {
				// fall through: treat as lost
			}
			stepDown("leader connection lost");
		}
		return tryToLead();
	}

	private boolean tryToLead() {
		Connection connection = null;
		try {
			Properties props = new Properties();
			props.setProperty("user", database.getUsername());
			props.setProperty("password", database.getPassword());
			props.setProperty("ApplicationName", "relay-leader-lock:" + name);
			props.setProperty("connectTimeout", "2");
			connection = DriverManager.getConnection(database.getJdbcUrl(), props);
			try (PreparedStatement lock = connection.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
				lock.setLong(1, LEADER_LOCK_KEY);
				try (ResultSet rs = lock.executeQuery()) {
					rs.next();
					if (!rs.getBoolean(1)) {
						connection.close();
						return false;
					}
				}
			}
			try (Statement settings = connection.createStatement()) {
				settings.execute("SET idle_session_timeout = '60s'");
			}
			leaderConnection = connection;
			leader.set(1);
			metrics.counter("ledger.relay.leadership.acquired", "relay", name).increment();
			log.info("relay {} is now the leader", name);
			return true;
		}
		catch (SQLException e) {
			closeQuietly(connection);
			log.debug("relay {} could not reach the database for the leader lock: {}", name, e.toString());
			return false;
		}
	}

	private void stepDown(String reason) {
		if (leaderConnection == null) {
			return;
		}
		// Closing the session releases the advisory lock.
		closeQuietly(leaderConnection);
		leaderConnection = null;
		leader.set(0);
		log.warn("relay {} is no longer the leader: {}", name, reason);
	}

	private static void closeQuietly(Connection connection) {
		if (connection == null) {
			return;
		}
		try {
			connection.close();
		}
		catch (SQLException e) {
			// already broken
		}
	}

	private static long nextBackoff(long current) {
		return current == 0 ? 100 : Math.min(current * 2, MAX_BACKOFF_MS);
	}

	private void sleep(long ms) {
		try {
			Thread.sleep(ms);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			running = false;
		}
	}
}
