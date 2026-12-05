package io.github.saisubhash9.statements.event;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.stereotype.Component;

/**
 * Parses and checks a record value. The Kafka deserializer is a plain StringDeserializer, which
 * cannot fail, so a malformed record always reaches the listener and the error handler. A JSON
 * deserializer that threw inside poll() would never reach them, and the partition would stall.
 */
@Component
public class EventParser {

	public static final JsonMapper JSON = JsonMapper.builder()
		.propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
		// Forward compatible: a producer may add fields without breaking this consumer.
		.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
		.build();

	public TransferPosted parse(String value) {
		if (value == null) {
			throw new InvalidEventException("record has no value");
		}
		TransferPosted event;
		try {
			event = JSON.readValue(value, TransferPosted.class);
		}
		catch (JacksonException e) {
			throw new InvalidEventException("not a TransferPosted event: " + e.getOriginalMessage(), e);
		}
		List<String> problems = problems(event);
		if (!problems.isEmpty()) {
			throw new InvalidEventException("invalid TransferPosted " + event.eventId() + ": " + problems);
		}
		return event;
	}

	private static List<String> problems(TransferPosted e) {
		List<String> problems = new ArrayList<>();
		if (!Objects.equals(e.schemaVersion(), 1)) {
			problems.add("schema_version must be 1, was " + e.schemaVersion());
		}
		if (e.eventId() == null || e.transferId() == null || e.postedAt() == null || e.currency() == null) {
			problems.add("event_id, transfer_id, posted_at and currency are required");
		}
		if (e.amountMinor() == null || e.amountMinor() <= 0) {
			problems.add("amount_minor must be positive");
		}
		if (e.entries() == null || e.entries().size() != 2) {
			problems.add("a transfer has exactly 2 entries");
			return problems;
		}
		for (TransferPosted.Entry entry : e.entries()) {
			if (entry == null || entry.entryId() == null || entry.accountId() == null || entry.amountMinor() == null
					|| entry.balanceAfterMinor() == null) {
				problems.add("every entry needs entry_id, account_id, amount_minor and balance_after_minor");
				return problems;
			}
		}
		long debit = e.entries().get(0).amountMinor();
		long credit = e.entries().get(1).amountMinor();
		if (e.amountMinor() != null && (debit != -e.amountMinor() || credit != e.amountMinor())) {
			problems.add("entries must be -amount then +amount");
		}
		return problems;
	}
}
