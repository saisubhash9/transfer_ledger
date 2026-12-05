package io.github.saisubhash9.statements.projection;

import java.util.UUID;

import io.github.saisubhash9.statements.event.EventParser;
import io.github.saisubhash9.statements.event.TransferPosted;
import io.github.saisubhash9.statements.support.StatementIntegrationTest;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * F13. Records that can never be applied go to the dead-letter topic, and the partition keeps
 * moving: a valid event behind them, on the same partition, is still applied.
 */
class DeadLetterIT extends StatementIntegrationTest {

	@Test
	void unusableRecordsGoToTheDltAndThePartitionKeepsFlowing() {
		String key = UUID.randomUUID().toString(); // one key, so all three land on one partition, in order
		UUID account = UUID.randomUUID();
		TransferPosted valid = transfer(account, UUID.randomUUID(), 500);
		ObjectNode unbalanced = (ObjectNode) EventParser.JSON.readTree(json(transfer(1_000)));
		unbalanced.put("amount_minor", 999);
		double dltBefore = count("statements.dlt");

		publish(key, "{not json");
		publish(key, unbalanced.toString());
		publish(key, json(valid));

		eventually(() -> assertThat(applied(valid)).isTrue());
		eventually(() -> assertThat(deadLetters(key)).hasSize(2));
		assertThat(count("statements.dlt")).isEqualTo(dltBefore + 2);
		assertThat(deadLetters(key)).extracting(r -> r.value()).containsExactly("{not json", unbalanced.toString());
		assertThat(lineCount(account)).isEqualTo(1);
	}
}
