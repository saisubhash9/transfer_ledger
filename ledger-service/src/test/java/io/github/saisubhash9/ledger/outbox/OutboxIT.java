package io.github.saisubhash9.ledger.outbox;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

import io.github.saisubhash9.ledger.support.LedgerApi;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxIT extends OutboxTestSupport {

	@Autowired
	private MeterRegistry metrics;

	/** G5: the posting transaction writes exactly one event, and a rejection writes none. */
	@Test
	void postingWritesOneOutboxRowAndRejectionWritesNone() {
		UUID transfer = postTransfer(2_500);
		assertThat(row(transfer).published()).isFalse();

		UUID poor = fundedCustomer(100);
		UUID other = fundedCustomer(0);
		String rejected = api.transfer(LedgerApi.newKey(), poor, other, 5_000, "USD").expectStatus(422)
			.json().get("id").asString();
		int rows = jdbc.sql("SELECT count(*) FROM outbox WHERE aggregate_id = :id")
			.param("id", UUID.fromString(rejected))
			.query(Integer.class)
			.single();
		assertThat(rows).isZero();
	}

	@Test
	void relayPublishesKeyedByTransferAndMarksTheRow() {
		UUID transfer = postTransfer(2_500);

		OutboxRelay.BatchResult result = relay.publishBatch();

		assertThat(result.published()).isEqualTo(1);
		OutboxRow row = row(transfer);
		assertThat(row.published()).isTrue();
		var records = recordsFor(transfer);
		assertThat(records).hasSize(1);
		ConsumerRecord<String, String> record = records.getFirst();
		assertThat(header(record, "event_id")).isEqualTo(row.eventId().toString());
		assertThat(header(record, "event_type")).isEqualTo("TransferPosted");

		JsonNode event = OutboxWriter.EVENT_JSON.readTree(record.value());
		assertThat(event.get("transfer_id").asString()).isEqualTo(transfer.toString());
		assertThat(event.get("entries").get(0).get("amount_minor").asLong()).isEqualTo(-2_500);
		assertThat(event.get("entries").get(1).get("amount_minor").asLong()).isEqualTo(2_500);
	}

	/** The producer and contracts/transfer-posted.v1.json must have exactly the same fields. */
	@Test
	void publishedEventMatchesTheContract() throws Exception {
		UUID transfer = postTransfer(700);
		relay.publishBatch();
		JsonNode published = OutboxWriter.EVENT_JSON.readTree(recordsFor(transfer).getFirst().value());
		JsonNode contract = OutboxWriter.EVENT_JSON
			.readTree(Files.readString(Path.of("..", "contracts", "transfer-posted.v1.json")));

		assertThat(fieldPaths(published, "")).isEqualTo(fieldPaths(contract, ""));
		assertThat(published.get("schema_version").asInt()).isEqualTo(1);
	}

	/** F8. Kafka unreachable: transfers keep committing, nothing is counted against the rows. */
	@Test
	void brokerDownThenUp() {
		UUID transfer = postTransfer(1_000);
		DefaultKafkaProducerFactory<String, String> unreachable = unreachableKafka();
		OutboxRelay deadBroker = new OutboxRelay(jdbc, new KafkaTemplate<>(unreachable), faults, metrics, topic, 100);

		OutboxRelay.BatchResult down;
		try {
			down = deadBroker.publishBatch();
		}
		finally {
			unreachable.destroy();
		}

		assertThat(down.brokerUnavailable()).isTrue();
		assertThat(down.published()).isZero();
		assertThat(row(transfer).published()).isFalse();
		assertThat(row(transfer).attempts()).isZero();

		UUID payer = fundedCustomer(10_000); // the API keeps posting without Kafka
		api.transfer(LedgerApi.newKey(), payer, fundedCustomer(0), 1_000, "USD").expectStatus(201);
		drain();
		assertThat(row(transfer).published()).isTrue();
		assertThat(recordsFor(transfer)).hasSize(1);
	}

	/**
	 * F9. A row Kafka always rejects (too large) is retried, then quarantined after 10 tries. Rows
	 * behind it are published on the first pass, so one bad row cannot stall the outbox.
	 */
	@Test
	void poisonRowIsQuarantinedAndLaterRowsFlow() {
		UUID anchor = postTransfer(100);
		Accounts later = fundedAccounts(); // before the poison row, so draining cannot touch it
		relay.publishBatch();
		long poisonId = jdbc.sql("""
				INSERT INTO outbox (event_id, event_type, aggregate_id, payload)
				VALUES (:eventId, 'PoisonTest', :aggregate, jsonb_build_object('pad', repeat('x', 1100000)))
				RETURNING id""")
			.param("eventId", UUID.randomUUID())
			.param("aggregate", anchor)
			.query(Long.class)
			.single();
		try {
			UUID behind = post(later, 300);

			OutboxRelay.BatchResult first = relay.publishBatch();
			assertThat(first.failed()).isEqualTo(1);
			assertThat(row(behind).published()).isTrue();

			for (int i = 1; i < OutboxRelay.MAX_ATTEMPTS; i++) {
				relay.publishBatch();
			}
			Map<String, Object> poison = jdbc.sql("SELECT attempts, failed_at, last_error FROM outbox WHERE id = :id")
				.param("id", poisonId)
				.query()
				.singleRow();
			assertThat(poison.get("attempts")).isEqualTo(OutboxRelay.MAX_ATTEMPTS);
			assertThat(poison.get("failed_at")).isNotNull();
			assertThat((String) poison.get("last_error")).contains("RecordTooLargeException");
			assertThat(metrics.get("ledger.outbox.failed").gauge().value()).isEqualTo(1.0);

			assertThat(relay.publishBatch().read()).as("quarantined rows are no longer polled").isZero();
		}
		finally {
			jdbc.sql("DELETE FROM outbox WHERE id = :id").param("id", poisonId).update();
		}
	}

	private static DefaultKafkaProducerFactory<String, String> unreachableKafka() {
		Map<String, Object> config = Map.of(
				ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:1",
				ProducerConfig.MAX_BLOCK_MS_CONFIG, 1_000,
				ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1_000,
				ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 2_000,
				ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
				ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		return new DefaultKafkaProducerFactory<>(config);
	}

	/** Every field path in a JSON document, like "entries[].entry_id". */
	private static TreeSet<String> fieldPaths(JsonNode node, String prefix) {
		TreeSet<String> paths = new TreeSet<>();
		if (node.isObject()) {
			for (var name : node.propertyNames()) {
				String path = prefix.isEmpty() ? name : prefix + "." + name;
				paths.add(path);
				paths.addAll(fieldPaths(node.get(name), path));
			}
		}
		else if (node.isArray()) {
			for (JsonNode element : node) {
				paths.addAll(fieldPaths(element, prefix + "[]"));
			}
		}
		return paths;
	}
}
