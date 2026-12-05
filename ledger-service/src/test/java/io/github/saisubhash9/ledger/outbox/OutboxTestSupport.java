package io.github.saisubhash9.ledger.outbox;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import io.github.saisubhash9.ledger.support.IntegrationTest;
import io.github.saisubhash9.ledger.support.LedgerApi;
import io.github.saisubhash9.ledger.support.TopicReader;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;

/** Shared setup for the outbox tests: an empty backlog, a way to post, and a way to read the topic. */
abstract class OutboxTestSupport extends IntegrationTest {

	@Autowired
	protected OutboxRelay relay;

	@Autowired
	private KafkaConnectionDetails kafka;

	@Value("${ledger.topic}")
	protected String topic;

	/** Other test classes post transfers without a relay. Publish their rows first. */
	@BeforeEach
	void drainBacklog() {
		drain();
	}

	protected void drain() {
		for (int i = 0; i < 1_000 && relay.publishBatch().read() > 0; i++) {
			// keep going until the backlog is empty
		}
	}

	protected record Accounts(UUID from, UUID to) {
	}

	/** Funding is a posted transfer too, with its own event. Publish it, so only the next one is pending. */
	protected Accounts fundedAccounts() {
		Accounts accounts = new Accounts(fundedCustomer(100_000), fundedCustomer(0));
		drain();
		return accounts;
	}

	protected UUID post(Accounts accounts, long amount) {
		String id = api.transfer(LedgerApi.newKey(), accounts.from(), accounts.to(), amount, "USD")
			.expectStatus(201)
			.json()
			.get("id")
			.asString();
		return UUID.fromString(id);
	}

	/** Exactly one new pending outbox row: this transfer's. */
	protected UUID postTransfer(long amount) {
		return post(fundedAccounts(), amount);
	}

	protected List<ConsumerRecord<String, String>> recordsFor(UUID transferId) {
		return TopicReader.readAll(kafka.getBootstrapServers(), topic)
			.stream()
			.filter(r -> transferId.toString().equals(r.key()))
			.toList();
	}

	protected List<String> bootstrapServers() {
		return kafka.getBootstrapServers();
	}

	protected static String header(ConsumerRecord<String, String> record, String name) {
		return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
	}

	protected OutboxRow row(UUID transferId) {
		return jdbc.sql("""
				SELECT event_id, published_at IS NOT NULL AS published, attempts, failed_at IS NOT NULL AS failed
				  FROM outbox WHERE aggregate_id = :id AND event_type = 'TransferPosted'""")
			.param("id", transferId)
			.query((rs, n) -> new OutboxRow(rs.getObject("event_id", UUID.class), rs.getBoolean("published"),
					rs.getInt("attempts"), rs.getBoolean("failed")))
			.single();
	}

	protected record OutboxRow(UUID eventId, boolean published, int attempts, boolean failed) {
	}
}
