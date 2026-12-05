package io.github.saisubhash9.ledger.outbox;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import io.github.saisubhash9.ledger.fault.Faults;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RetriableException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/**
 * Publishes pending outbox rows to Kafka (DESIGN.md section 5). One call is one batch.
 *
 * <p>No database transaction is open while it waits on Kafka. It reads a batch, sends it, waits
 * for the acks, then marks the acked rows. A crash between the ack and the mark sends those rows
 * again on restart, with the same event_id. That is the at-least-once window, and the consumer's
 * inbox absorbs it. Producer idempotence cannot: it only dedupes retries within one producer session.
 */
@Component
public class OutboxRelay {

	public static final String AFTER_ACK = "relay-after-ack";

	/** Permanent failures before a row is quarantined, so it cannot block the rows behind it. */
	static final int MAX_ATTEMPTS = 10;

	private final JdbcClient jdbc;
	private final KafkaTemplate<String, String> kafka;
	private final Faults faults;
	private final MeterRegistry metrics;
	private final String topic;
	private final int batchSize;

	public OutboxRelay(JdbcClient jdbc, KafkaTemplate<String, String> kafka, Faults faults, MeterRegistry metrics,
			@Value("${ledger.topic}") String topic, @Value("${ledger.outbox.batch-size:100}") int batchSize) {
		this.jdbc = jdbc;
		this.kafka = kafka;
		this.faults = faults;
		this.metrics = metrics;
		this.topic = topic;
		this.batchSize = batchSize;
	}

	/**
	 * @param read rows taken from the outbox
	 * @param published rows Kafka acked and that are now marked
	 * @param failed rows Kafka rejected for good (they count toward quarantine)
	 * @param brokerUnavailable a retriable error (timeout, no leader): back off, nothing was counted
	 */
	public record BatchResult(int read, int published, int failed, boolean brokerUnavailable) {
	}

	private record Pending(long id, UUID eventId, String eventType, UUID aggregateId, String payload) {
	}

	private record Sent(Pending row, CompletableFuture<SendResult<String, String>> ack) {
	}

	public BatchResult publishBatch() {
		// Autocommit read. Rows that commit later with a lower id are still found: the poll asks
		// "not yet published", not "id greater than the last one I saw".
		List<Pending> rows = jdbc.sql("""
				SELECT id, event_id, event_type, aggregate_id, payload::text AS payload
				  FROM outbox
				 WHERE published_at IS NULL AND failed_at IS NULL
				 ORDER BY id
				 LIMIT :limit""")
			.param("limit", batchSize)
			.query((rs, n) -> new Pending(rs.getLong("id"), rs.getObject("event_id", UUID.class),
					rs.getString("event_type"), rs.getObject("aggregate_id", UUID.class), rs.getString("payload")))
			.list();
		if (rows.isEmpty()) {
			return new BatchResult(0, 0, 0, false);
		}

		// Send everything first, so the producer can batch and pipeline. Stop early if the broker is
		// unreachable, or every send would wait max.block.ms for metadata in turn.
		List<Sent> sent = new ArrayList<>();
		for (Pending row : rows) {
			Sent s = new Sent(row, send(row));
			sent.add(s);
			if (s.ack().isCompletedExceptionally() && isRetriable(failureOf(s.ack()))) {
				break;
			}
		}

		List<Long> acked = new ArrayList<>();
		int failed = 0;
		boolean brokerUnavailable = false;
		for (Sent s : sent) {
			Throwable failure = failureOf(s.ack());
			if (failure == null) {
				acked.add(s.row().id());
			}
			else if (isRetriable(failure)) {
				brokerUnavailable = true;
			}
			else {
				recordPermanentFailure(s.row(), failure);
				failed++;
			}
		}

		if (!acked.isEmpty()) {
			// The crash window: Kafka has these records, the outbox does not know yet.
			faults.fire(AFTER_ACK);
			jdbc.sql("UPDATE outbox SET published_at = now() WHERE id IN (:ids) AND published_at IS NULL")
				.param("ids", acked)
				.update();
			metrics.counter("ledger.outbox.published").increment(acked.size());
		}
		return new BatchResult(rows.size(), acked.size(), failed, brokerUnavailable);
	}

	private CompletableFuture<SendResult<String, String>> send(Pending row) {
		ProducerRecord<String, String> record = new ProducerRecord<>(topic, row.aggregateId().toString(),
				row.payload());
		record.headers().add("event_id", row.eventId().toString().getBytes(StandardCharsets.UTF_8));
		record.headers().add("event_type", row.eventType().getBytes(StandardCharsets.UTF_8));
		try {
			return kafka.send(record);
		}
		catch (RuntimeException e) {
			return CompletableFuture.failedFuture(e);
		}
	}

	/** Waits for the ack. Bounded by the producer's delivery.timeout.ms. Null means acked. */
	private static Throwable failureOf(CompletableFuture<?> ack) {
		try {
			ack.join();
			return null;
		}
		catch (CompletionException e) {
			return e.getCause() == null ? e : e.getCause();
		}
	}

	/** Kafka marks transient errors (timeouts, leader changes) as RetriableException. */
	static boolean isRetriable(Throwable error) {
		for (Throwable t = error; t != null; t = t.getCause()) {
			if (t instanceof RetriableException) {
				return true;
			}
		}
		return false;
	}

	private void recordPermanentFailure(Pending row, Throwable failure) {
		jdbc.sql("""
				UPDATE outbox
				   SET attempts   = attempts + 1,
				       last_error = :error,
				       failed_at  = CASE WHEN attempts + 1 >= :max THEN now() END
				 WHERE id = :id""")
			.param("error", rootMessage(failure))
			.param("max", MAX_ATTEMPTS)
			.param("id", row.id())
			.update();
	}

	private static String rootMessage(Throwable error) {
		Throwable root = error;
		while (root.getCause() != null) {
			root = root.getCause();
		}
		String message = root.getClass().getSimpleName() + ": " + root.getMessage();
		return message.length() > 500 ? message.substring(0, 500) : message;
	}
}
