package io.github.saisubhash9.statements.projection;

import java.util.UUID;

import io.github.saisubhash9.statements.event.TransferPosted;
import io.github.saisubhash9.statements.support.StatementIntegrationTest;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import static org.assertj.core.api.Assertions.assertThat;

class ProjectionIT extends StatementIntegrationTest {

	@Test
	void appliesAnEventToStatementLinesAndDailyTotals() {
		UUID from = UUID.randomUUID();
		UUID to = UUID.randomUUID();
		TransferPosted event = transfer(from, to, 2_500);

		publish(event);

		eventually(() -> assertThat(applied(event)).isTrue());
		JsonNode statement = getJson("/accounts/" + from + "/statement");
		assertThat(statement.get("lines")).hasSize(1);
		assertThat(statement.get("lines").get(0).get("amountMinor").asLong()).isEqualTo(-2_500);
		assertThat(statement.get("lines").get(0).get("transferId").asString()).isEqualTo(event.transferId().toString());
		assertThat(statement.get("asOf").isNull()).isFalse();

		JsonNode fromTotals = getJson("/accounts/" + from + "/daily-totals").get(0);
		assertThat(fromTotals.get("debitsMinor").asLong()).isEqualTo(2_500);
		assertThat(fromTotals.get("creditsMinor").asLong()).isZero();
		JsonNode toTotals = getJson("/accounts/" + to + "/daily-totals").get(0);
		assertThat(toTotals.get("creditsMinor").asLong()).isEqualTo(2_500);
		assertThat(toTotals.get("entryCount").asInt()).isEqualTo(1);
	}

	@Test
	void statementPagesByEntryId() {
		UUID account = UUID.randomUUID();
		TransferPosted first = transfer(account, UUID.randomUUID(), 100);
		TransferPosted second = transfer(account, UUID.randomUUID(), 200);
		TransferPosted third = transfer(account, UUID.randomUUID(), 300);
		publish(first);
		publish(second);
		publish(third);
		eventually(() -> assertThat(lineCount(account)).isEqualTo(3));

		JsonNode page1 = getJson("/accounts/" + account + "/statement?limit=2");
		assertThat(page1.get("lines")).hasSize(2);
		long next = page1.get("nextAfterEntryId").asLong();
		assertThat(next).isEqualTo(second.entries().getFirst().entryId());

		JsonNode page2 = getJson("/accounts/" + account + "/statement?limit=2&afterEntryId=" + next);
		assertThat(page2.get("lines")).hasSize(1);
		assertThat(page2.get("lines").get(0).get("amountMinor").asLong()).isEqualTo(-300);
		assertThat(page2.get("nextAfterEntryId").isNull()).isTrue();
	}
}
