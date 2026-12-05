package io.github.saisubhash9.ledger.support;

import java.util.UUID;

import io.github.saisubhash9.ledger.TestcontainersConfiguration;
import io.github.saisubhash9.ledger.fault.Faults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Base for the *IT classes: the real app on a random port, against Postgres 17 and Kafka 4.4 in
 * Testcontainers. Fault hooks throw instead of halting, and no relay loop runs: tests call
 * OutboxRelay.publishBatch() themselves, so every step happens when the test says.
 * Every subclass has the same configuration, so Spring caches one context and one container for
 * the whole run. Tests create their own accounts, so they never depend on each other's data.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
		properties = { "ledger.fault-action=throw", "ledger.kafka.create-topics=true" })
@Import(TestcontainersConfiguration.class)
public abstract class IntegrationTest {

	@LocalServerPort
	private int port;

	@Autowired
	protected JdbcClient jdbc;

	@Autowired
	protected Faults faults;

	protected LedgerApi api;

	@BeforeEach
	void connectApi() {
		api = new LedgerApi(port);
	}

	@AfterEach
	void disarmFaults() {
		faults.disarmAll();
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
