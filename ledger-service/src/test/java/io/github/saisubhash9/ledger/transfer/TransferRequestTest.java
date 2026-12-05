package io.github.saisubhash9.ledger.transfer;

import java.util.UUID;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TransferRequestTest {

	private final UUID a = UUID.fromString("00000000-0000-0000-0000-00000000000a");
	private final UUID b = UUID.fromString("00000000-0000-0000-0000-00000000000b");

	@Test
	void sameRequestHashesTheSame() {
		assertThat(new TransferRequest(a, b, 2500L, "USD").hash())
			.isEqualTo(new TransferRequest(a, b, 2500L, "USD").hash())
			.hasSize(32);
	}

	@Test
	void everyFieldChangesTheHash() {
		byte[] original = new TransferRequest(a, b, 2500L, "USD").hash();
		assertThat(new TransferRequest(b, a, 2500L, "USD").hash()).isNotEqualTo(original);
		assertThat(new TransferRequest(a, b, 2501L, "USD").hash()).isNotEqualTo(original);
		assertThat(new TransferRequest(a, b, 2500L, "EUR").hash()).isNotEqualTo(original);
	}
}
