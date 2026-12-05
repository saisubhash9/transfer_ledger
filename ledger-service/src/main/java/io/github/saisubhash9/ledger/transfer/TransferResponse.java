package io.github.saisubhash9.ledger.transfer;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Built only from stored rows, so a replay returns exactly what the first call returned. */
public record TransferResponse(
		UUID id,
		String status,
		String rejectReason,
		UUID fromAccountId,
		UUID toAccountId,
		long amountMinor,
		String currency,
		Instant createdAt,
		List<Entry> entries) {

	public record Entry(long entryId, UUID accountId, long amountMinor, long balanceAfterMinor) {
	}

	boolean posted() {
		return "posted".equals(status);
	}
}
