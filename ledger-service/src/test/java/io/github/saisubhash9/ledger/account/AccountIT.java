package io.github.saisubhash9.ledger.account;

import java.util.Map;
import java.util.UUID;

import io.github.saisubhash9.ledger.support.IntegrationTest;
import io.github.saisubhash9.ledger.support.LedgerApi.Response;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class AccountIT extends IntegrationTest {

	@Test
	void createsAnAccountAtZero() {
		Response created = api.post("/accounts", Map.of("kind", "customer", "currency", "USD"), null).expectStatus(201);
		UUID id = UUID.fromString(created.json().get("id").asString());

		assertThat(created.headers().firstValue("Location")).hasValue("/accounts/" + id);
		assertThat(created.json().get("balanceMinor").asLong()).isZero();
		assertThat(api.get("/accounts/" + id).expectStatus(200).body()).isEqualTo(created.body());
	}

	@Test
	void rejectsUnknownKindsAndCurrencies() {
		api.post("/accounts", Map.of("kind", "savings", "currency", "USD"), null).expectStatus(400);
		api.post("/accounts", Map.of("kind", "customer", "currency", "usd"), null).expectStatus(400);
		api.post("/accounts", Map.of("kind", "customer", "currency", "ZZZ"), null).expectStatus(400);
		api.post("/accounts", "{not json", null).expectStatus(400);
	}
}
