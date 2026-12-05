package io.github.saisubhash9.ledger.outbox;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Two relays, one advisory lock. Only the leader publishes. When the leader's session ends, the
 * standby takes over within its one-second poll, and publishing continues without loss.
 */
class RelayLeaderIT extends OutboxTestSupport {

	@Autowired
	private JdbcConnectionDetails database;

	@Autowired
	private MeterRegistry metrics;

	private RelayRunner first;
	private RelayRunner second;

	@AfterEach
	void stopRelays() {
		if (first != null) {
			first.stop();
		}
		if (second != null) {
			second.stop();
		}
	}

	@Test
	void onlyOneRelayLeadsAtATime() throws Exception {
		first = runner("first");
		second = runner("second");
		first.start();
		second.start();
		await().atMost(Duration.ofSeconds(5)).until(() -> first.isLeader() || second.isLeader());

		Instant end = Instant.now().plusSeconds(3);
		while (Instant.now().isBefore(end)) {
			assertThat(first.isLeader() && second.isLeader()).as("two leaders at once").isFalse();
			Thread.sleep(20);
		}
	}

	@Test
	void standbyTakesOverWhenTheLeaderGoesAway() {
		Accounts before = fundedAccounts();
		Accounts after = fundedAccounts();
		first = runner("first");
		first.start();
		await().atMost(Duration.ofSeconds(5)).until(first::isLeader);
		second = runner("second");
		second.start();

		UUID t1 = post(before, 100);
		await().atMost(Duration.ofSeconds(10)).until(() -> row(t1).published());
		assertThat(second.isLeader()).isFalse();

		Instant leaderGone = Instant.now();
		first.stop(); // its session ends, so Postgres releases the lock
		await().atMost(Duration.ofSeconds(5)).until(second::isLeader);
		Duration failover = Duration.between(leaderGone, Instant.now());

		UUID t2 = post(after, 200);
		await().atMost(Duration.ofSeconds(10)).until(() -> row(t2).published());
		assertThat(failover).isLessThan(Duration.ofSeconds(3));
	}

	private RelayRunner runner(String name) {
		return new RelayRunner(relay, database, metrics, name + "-" + UUID.randomUUID().toString().substring(0, 8));
	}
}
