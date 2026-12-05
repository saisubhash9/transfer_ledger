package io.github.saisubhash9.ledger.transfer;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * The {@code ledger.transfer-posted.v1} event. Serialized in snake_case; the sample in
 * contracts/transfer-posted.v1.json is the contract both services test against.
 * Adding a field is compatible (consumers ignore unknown fields). Renaming or removing one needs v2.
 */
public record TransferPostedEvent(
		UUID eventId,
		int schemaVersion,
		UUID transferId,
		Instant postedAt,
		long amountMinor,
		String currency,
		List<Entry> entries) {

	public static final String TYPE = "TransferPosted";
	public static final int SCHEMA_VERSION = 1;

	public record Entry(long entryId, UUID accountId, long amountMinor, long balanceAfterMinor) {
	}

	static TransferPostedEvent of(TransferResponse transfer) {
		List<Entry> entries = transfer.entries()
			.stream()
			.map(e -> new Entry(e.entryId(), e.accountId(), e.amountMinor(), e.balanceAfterMinor()))
			.toList();
		return new TransferPostedEvent(UUID.randomUUID(), SCHEMA_VERSION, transfer.id(), transfer.createdAt(),
				transfer.amountMinor(), transfer.currency(), entries);
	}
}
