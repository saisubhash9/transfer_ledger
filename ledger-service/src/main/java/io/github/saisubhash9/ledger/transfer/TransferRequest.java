package io.github.saisubhash9.ledger.transfer;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

public record TransferRequest(
		@NotNull UUID fromAccountId,
		@NotNull UUID toAccountId,
		@NotNull @Positive @Max(MAX_AMOUNT_MINOR) Long amountMinor,
		@NotNull @Pattern(regexp = "[A-Z]{3}") String currency) {

	/** Per-transfer limit: 1,000,000.00 in minor units. */
	public static final long MAX_AMOUNT_MINOR = 100_000_000L;

	/**
	 * SHA-256 over the fields that define the transfer. A replay with the same key must hash the
	 * same, or it is a different request reusing the key (409). The separator cannot appear inside a
	 * UUID, a number or a currency code, so two different requests cannot produce the same string.
	 */
	byte[] hash() {
		String canonical = fromAccountId + "|" + toAccountId + "|" + amountMinor + "|" + currency;
		try {
			return MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
		}
		catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("every JVM ships SHA-256", e);
		}
	}
}
