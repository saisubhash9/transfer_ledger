package io.github.saisubhash9.statements.projection;

import java.util.UUID;

import io.github.saisubhash9.statements.event.TransferPosted;
import io.github.saisubhash9.statements.support.StatementIntegrationTest;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The inbox makes at-least-once delivery safe (G6). Each test delivers one event more than once,
 * the way a relay crash (F7) or a consumer crash (F10) would, and the counters must move once.
 */
class InboxIT extends StatementIntegrationTest {

	/** The relay published the same row twice (OutboxCrashIT in the ledger shows how). */
	@Test
	void republishedEventIsAppliedOnce() {
		UUID account = UUID.randomUUID();
		TransferPosted event = transfer(account, UUID.randomUUID(), 1_000);
		double skippedBefore = count("statements.duplicates.skipped");

		publish(event);
		publish(event);
		publish(event);

		eventually(() -> assertThat(count("statements.duplicates.skipped")).isEqualTo(skippedBefore + 2));
		assertThat(lineCount(account)).isEqualTo(1);
		assertThat(entryCount(account)).isEqualTo(1);
	}

	/**
	 * F10. The consumer commits the DB transaction, then dies before Kafka records the offset.
	 * The record comes back, and the inbox row says it was already applied.
	 */
	@Test
	void crashAfterDbCommitIsSkippedOnRedelivery() {
		UUID account = UUID.randomUUID();
		TransferPosted event = transfer(account, UUID.randomUUID(), 1_000);
		double skippedBefore = count("statements.duplicates.skipped");
		double firedBefore = faults.firedCount(StatementProjector.AFTER_COMMIT);
		faults.arm(StatementProjector.AFTER_COMMIT, 1);

		publish(event);

		eventually(() -> assertThat(count("statements.duplicates.skipped")).isEqualTo(skippedBefore + 1));
		assertThat(faults.firedCount(StatementProjector.AFTER_COMMIT)).isEqualTo(firedBefore + 1);
		assertThat(lineCount(account)).isEqualTo(1);
		assertThat(entryCount(account)).isEqualTo(1);
	}

	/**
	 * F11. The consumer dies inside the DB transaction, after writing the lines and counters but
	 * before COMMIT. Everything rolls back, including the inbox row, and the retry applies it once.
	 */
	@Test
	void crashBeforeDbCommitIsAppliedOnce() {
		UUID account = UUID.randomUUID();
		TransferPosted event = transfer(account, UUID.randomUUID(), 1_000);
		double skippedBefore = count("statements.duplicates.skipped");
		double firedBefore = faults.firedCount(StatementProjector.BEFORE_COMMIT);
		faults.arm(StatementProjector.BEFORE_COMMIT, 1);

		publish(event);

		eventually(() -> assertThat(applied(event)).isTrue());
		assertThat(faults.firedCount(StatementProjector.BEFORE_COMMIT)).isEqualTo(firedBefore + 1);
		assertThat(lineCount(account)).isEqualTo(1);
		assertThat(entryCount(account)).isEqualTo(1);
		assertThat(count("statements.duplicates.skipped")).as("the first attempt left nothing behind")
			.isEqualTo(skippedBefore);
	}
}
