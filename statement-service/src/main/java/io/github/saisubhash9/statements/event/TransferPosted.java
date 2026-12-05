package io.github.saisubhash9.statements.event;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * This service's own copy of the ledger.transfer-posted.v1 contract (contracts/transfer-posted.v1.json).
 * Each service owns its copy, so neither has to deploy when the other does. Boxed types, so a
 * missing field arrives as null and validation can name it.
 */
public record TransferPosted(
		UUID eventId,
		Integer schemaVersion,
		UUID transferId,
		Instant postedAt,
		Long amountMinor,
		String currency,
		List<Entry> entries) {

	public record Entry(Long entryId, UUID accountId, Long amountMinor, Long balanceAfterMinor) {
	}
}
