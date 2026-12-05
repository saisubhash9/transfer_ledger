package io.github.saisubhash9.ledger.support;

import java.util.UUID;

import io.github.saisubhash9.ledger.TestcontainersConfiguration;
import org.junit.jupiter.api.BeforeEach;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Base for the *IT classes: the real app on a random port, against Postgres 17 in Testcontainers.
 * Every subclass has the same configuration, so Spring caches one context and one container for
 * the whole run. Tests create their own accounts, so they never depend on each other's data.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestcontainersConfiguration.class)
public abstract class IntegrationTest {

	@LocalServerPort
	private int port;

	@Autowired
	protected JdbcClient jdbc;

	protected LedgerApi api;

	@BeforeEach
	void connectApi() {
		api = new LedgerApi(port);
	}

	/** A customer account funded from a fresh external account, through the normal posting path. */
	protected UUID fundedCustomer(long amountMinor) {
		UUID customer = api.createAccount("customer", "USD");
		if (amountMinor > 0) {
			UUID external = api.createAccount("external", "USD");
			api.transfer(LedgerApi.newKey(), external, customer, amountMinor, "USD").expectStatus(201);
		}
		return customer;
	}

	protected int transferCount(String idempotencyKey) {
		return jdbc.sql("SELECT count(*) FROM transfers WHERE idempotency_key = :key")
			.param("key", idempotencyKey)
			.query(Integer.class)
			.single();
	}
}
