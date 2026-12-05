package io.github.saisubhash9.ledger.outbox;

import java.util.UUID;

import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.Assert;

/** Writes an event into the outbox, inside the caller's business transaction. */
@Component
public class OutboxWriter {

	/** Events use snake_case on the wire (DESIGN.md section 4), unlike the camelCase REST API. */
	static final JsonMapper EVENT_JSON = JsonMapper.builder()
		.propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
		.build();

	private final JdbcClient jdbc;

	OutboxWriter(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	public void append(UUID eventId, String eventType, UUID aggregateId, Object payload) {
		// Outside a transaction this row could commit without its business change, or the reverse.
		Assert.state(TransactionSynchronizationManager.isActualTransactionActive(),
				"an outbox row must be written in the same transaction as the change it announces");
		jdbc.sql("""
				INSERT INTO outbox (event_id, event_type, aggregate_id, payload)
				VALUES (:eventId, :eventType, :aggregateId, CAST(:payload AS jsonb))""")
			.param("eventId", eventId)
			.param("eventType", eventType)
			.param("aggregateId", aggregateId)
			.param("payload", EVENT_JSON.writeValueAsString(payload))
			.update();
	}
}
