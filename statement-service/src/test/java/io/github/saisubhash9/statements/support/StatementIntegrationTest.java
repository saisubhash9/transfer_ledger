package io.github.saisubhash9.statements.support;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

import io.github.saisubhash9.statements.TestcontainersConfiguration;
import io.github.saisubhash9.statements.event.EventParser;
import io.github.saisubhash9.statements.event.TransferPosted;
import io.github.saisubhash9.statements.fault.Faults;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.awaitility.Awaitility;
import org.awaitility.core.ThrowingRunnable;
import org.junit.jupiter.api.AfterEach;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * The real service against Postgres and Kafka in Testcontainers. The test plays the ledger relay:
 * it publishes events to the topic, then waits for the listener to apply them.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
		properties = "statements.fault-action=throw")
@Import({ TestcontainersConfiguration.class, TestTopics.class })
public abstract class StatementIntegrationTest {

	/** Entry ids are the statement_lines primary key. Start each run somewhere random. */
	private static final AtomicLong ENTRY_IDS = new AtomicLong(ThreadLocalRandom.current().nextLong(1L << 40));

	@LocalServerPort
	private int port;

	@Autowired
	protected JdbcClient jdbc;

	@Autowired
	protected Faults faults;

	@Autowired
	protected MeterRegistry metrics;

	@Autowired
	private KafkaTemplate<String, String> kafka;

	@Autowired
	private KafkaConnectionDetails kafkaConnection;

	@Value("${statements.topic}")
	protected String topic;

	@AfterEach
	void disarmFaults() {
		faults.disarmAll();
	}

	/** A valid event moving {@code amount} from one new account to another. */
	protected static TransferPosted transfer(long amount) {
		return transfer(UUID.randomUUID(), UUID.randomUUID(), amount);
	}

	protected static TransferPosted transfer(UUID from, UUID to, long amount) {
		long debitId = ENTRY_IDS.incrementAndGet();
		long creditId = ENTRY_IDS.incrementAndGet();
		return new TransferPosted(UUID.randomUUID(), 1, UUID.randomUUID(), Instant.now(), amount, "USD", List.of(
				new TransferPosted.Entry(debitId, from, -amount, 10_000 - amount),
				new TransferPosted.Entry(creditId, to, amount, amount)));
	}

	protected static String json(TransferPosted event) {
		return EventParser.JSON.writeValueAsString(event);
	}

	/** Keyed by transfer id, like the relay, and waits for Kafka's ack. */
	protected void publish(TransferPosted event) {
		publish(event.transferId().toString(), json(event));
	}

	protected void publish(String key, String value) {
		kafka.send(topic, key, value).join();
	}

	protected static void eventually(ThrowingRunnable assertion) {
		Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100)).untilAsserted(assertion);
	}

	protected int lineCount(UUID account) {
		return jdbc.sql("SELECT count(*) FROM statement_lines WHERE account_id = :a")
			.param("a", account)
			.query(Integer.class)
			.single();
	}

	protected int entryCount(UUID account) {
		return jdbc.sql("SELECT coalesce(sum(entry_count), 0) FROM daily_totals WHERE account_id = :a")
			.param("a", account)
			.query(Integer.class)
			.single();
	}

	protected boolean applied(TransferPosted event) {
		return jdbc.sql("SELECT count(*) FROM inbox WHERE event_id = :id")
			.param("id", event.eventId())
			.query(Integer.class)
			.single() == 1;
	}

	/** Sums every counter with this name. Tagged counters (one per error type) are separate meters. */
	protected double count(String name) {
		return metrics.find(name).counters().stream().mapToDouble(Counter::count).sum();
	}

	protected List<ConsumerRecord<String, String>> deadLetters(String key) {
		return TopicReader.readAll(kafkaConnection.getBootstrapServers(), topic + ".DLT")
			.stream()
			.filter(r -> key.equals(r.key()))
			.toList();
	}

	protected JsonNode getJson(String path) {
		try {
			HttpResponse<String> response = HttpClient.newHttpClient()
				.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
						HttpResponse.BodyHandlers.ofString());
			if (response.statusCode() != 200) {
				throw new AssertionError("GET " + path + " returned " + response.statusCode() + ": " + response.body());
			}
			return JsonMapper.builder().build().readTree(response.body());
		}
		catch (IOException e) {
			throw new IllegalStateException(e);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException(e);
		}
	}
}
