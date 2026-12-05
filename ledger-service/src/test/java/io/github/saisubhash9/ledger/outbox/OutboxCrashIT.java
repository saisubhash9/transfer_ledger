package io.github.saisubhash9.ledger.outbox;

import java.util.UUID;

import io.github.saisubhash9.ledger.fault.SimulatedCrash;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * F7. The relay dies after Kafka acked the batch but before it marked the rows. On restart it
 * publishes the same rows again, with the same event_id. The topic now holds a duplicate, which
 * the statement-service inbox must absorb (its own tests cover that half).
 */
class OutboxCrashIT extends OutboxTestSupport {

	@Test
	void crashAfterAckRepublishesWithTheSameEventId() {
		UUID transfer = postTransfer(4_000);
		double firedBefore = faults.firedCount(OutboxRelay.AFTER_ACK);
		faults.arm(OutboxRelay.AFTER_ACK, 1);

		assertThatThrownBy(relay::publishBatch).isInstanceOf(SimulatedCrash.class);

		assertThat(faults.firedCount(OutboxRelay.AFTER_ACK)).isEqualTo(firedBefore + 1);
		assertThat(recordsFor(transfer)).as("Kafka got it").hasSize(1);
		assertThat(row(transfer).published()).as("but the outbox was never told").isFalse();

		OutboxRelay.BatchResult restart = relay.publishBatch();

		assertThat(restart.published()).isEqualTo(1);
		assertThat(row(transfer).published()).isTrue();
		var records = recordsFor(transfer);
		assertThat(records).hasSize(2);
		assertThat(records).extracting(r -> header(r, "event_id")).containsOnly(row(transfer).eventId().toString());
		assertThat(records.get(1).value()).isEqualTo(records.get(0).value());
	}
}
