package io.github.saisubhash9.statements.event;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventParserTest {

	private final EventParser parser = new EventParser();

	/** The same file the ledger's OutboxIT checks its published events against. */
	@Test
	void parsesTheSharedContractSample() throws Exception {
		TransferPosted event = parser.parse(Files.readString(Path.of("..", "contracts", "transfer-posted.v1.json")));

		assertThat(event.amountMinor()).isEqualTo(2_500);
		assertThat(event.entries()).hasSize(2);
		assertThat(event.entries().getFirst().amountMinor()).isEqualTo(-2_500);
	}

	@Test
	void ignoresFieldsAddedByANewerProducer() throws Exception {
		String sample = Files.readString(Path.of("..", "contracts", "transfer-posted.v1.json"));
		String withExtra = sample.replaceFirst("\\{", "{\"merchant_category\": \"5411\",");

		assertThat(parser.parse(withExtra).currency()).isEqualTo("USD");
	}

	@ParameterizedTest
	@ValueSource(strings = {
		"{not json",
		"[]",
		"{\"schema_version\": 1}",
		"{\"event_id\": \"7c9e6679-7425-40de-944b-e07fc1f90ae7\", \"schema_version\": 2}",
	})
	void rejectsRecordsThatCanNeverBeApplied(String value) {
		assertThatThrownBy(() -> parser.parse(value)).isInstanceOf(InvalidEventException.class);
	}

	@Test
	void rejectsEntriesThatDoNotMatchTheAmount() throws Exception {
		String sample = Files.readString(Path.of("..", "contracts", "transfer-posted.v1.json"));
		String unbalanced = sample.replace("\"amount_minor\": -2500", "\"amount_minor\": -2400");

		assertThatThrownBy(() -> parser.parse(unbalanced)).isInstanceOf(InvalidEventException.class)
			.hasMessageContaining("-amount then +amount");
	}

	@Test
	void rejectsARecordWithNoValue() {
		assertThatThrownBy(() -> parser.parse(null)).isInstanceOf(InvalidEventException.class);
	}
}
