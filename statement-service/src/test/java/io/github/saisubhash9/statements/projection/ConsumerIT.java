package io.github.saisubhash9.statements.projection;

import java.sql.Connection;
import java.sql.Statement;
import java.util.UUID;

import javax.sql.DataSource;

import io.github.saisubhash9.statements.event.TransferPosted;
import io.github.saisubhash9.statements.support.StatementIntegrationTest;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * F12, in miniature. The database refuses writes for a few seconds: here, another session holds
 * an exclusive lock on the inbox, so the consumer's insert hits its 2 s lock_timeout. That is a
 * transient error. It must be retried until it works, and must not go to the dead-letter topic.
 * (The full version, stopping statements-db for 30 s, runs in phase 3's chaos run.)
 */
class ConsumerIT extends StatementIntegrationTest {

	@Autowired
	private DataSource dataSource;

	@Test
	void transientDatabaseErrorIsRetriedNotDeadLettered() throws Exception {
		UUID account = UUID.randomUUID();
		TransferPosted event = transfer(account, UUID.randomUUID(), 800);
		double failuresBefore = count("statements.delivery.failures");
		double dltBefore = count("statements.dlt");

		try (Connection outage = dataSource.getConnection(); Statement sql = outage.createStatement()) {
			outage.setAutoCommit(false);
			sql.execute("LOCK TABLE inbox IN ACCESS EXCLUSIVE MODE");
			publish(event);
			// Do not query inbox here: this test's own lock would block the query forever.
			eventually(() -> assertThat(count("statements.delivery.failures")).isGreaterThan(failuresBefore));
			outage.rollback();
		}

		eventually(() -> assertThat(applied(event)).isTrue());
		assertThat(lineCount(account)).isEqualTo(1);
		assertThat(count("statements.dlt")).isEqualTo(dltBefore);
		assertThat(deadLetters(event.transferId().toString())).isEmpty();
	}
}
