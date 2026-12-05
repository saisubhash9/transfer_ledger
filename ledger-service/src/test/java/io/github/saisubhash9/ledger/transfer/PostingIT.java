package io.github.saisubhash9.ledger.transfer;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import io.github.saisubhash9.ledger.support.IntegrationTest;
import io.github.saisubhash9.ledger.support.LedgerApi;
import io.github.saisubhash9.ledger.support.LedgerApi.Response;
import io.github.saisubhash9.ledger.support.LedgerChecks;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import org.springframework.beans.factory.annotation.Autowired;

import static org.assertj.core.api.Assertions.assertThat;

class PostingIT extends IntegrationTest {

	@Autowired
	private MeterRegistry metrics;

	@Test
	void postsTwoEntriesAndMovesBothBalances() {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);

		Response response = api.transfer(LedgerApi.newKey(), from, to, 2_500, "USD").expectStatus(201);

		JsonNode transfer = response.json();
		assertThat(transfer.get("status").asString()).isEqualTo("posted");
		JsonNode debit = transfer.get("entries").get(0);
		JsonNode credit = transfer.get("entries").get(1);
		assertThat(debit.get("accountId").asString()).isEqualTo(from.toString());
		assertThat(debit.get("amountMinor").asLong()).isEqualTo(-2_500);
		assertThat(debit.get("balanceAfterMinor").asLong()).isEqualTo(7_500);
		assertThat(credit.get("accountId").asString()).isEqualTo(to.toString());
		assertThat(credit.get("amountMinor").asLong()).isEqualTo(2_500);
		assertThat(credit.get("balanceAfterMinor").asLong()).isEqualTo(2_500);
		assertThat(api.balance(from)).isEqualTo(7_500);
		assertThat(api.balance(to)).isEqualTo(2_500);

		Response read = api.get("/transfers/" + transfer.get("id").asString()).expectStatus(200);
		assertThat(read.body()).isEqualTo(response.body());
	}

	@Test
	void unknownIdsAre404AndMalformedIdsAre400() {
		api.get("/transfers/" + UUID.randomUUID()).expectStatus(404);
		api.get("/accounts/" + UUID.randomUUID()).expectStatus(404);
		api.get("/accounts/not-a-uuid").expectStatus(400);
	}

	/**
	 * F5. A trigger fails the credit entry, after the debit entry and both balance updates ran.
	 * Nothing may survive, and a retry with the same key must then post normally.
	 */
	@Test
	void failureMidTransactionLeavesNothing() {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		String key = LedgerApi.newKey();
		long poison = 4_242;

		jdbc.sql("""
				CREATE FUNCTION test_fail_credit() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
				  IF NEW.amount_minor = %d THEN RAISE EXCEPTION 'injected failure'; END IF;
				  RETURN NEW;
				END $$""".formatted(poison)).update();
		jdbc.sql("""
				CREATE TRIGGER test_fail_credit BEFORE INSERT ON journal_entries
				FOR EACH ROW EXECUTE FUNCTION test_fail_credit()""").update();
		try {
			api.transfer(key, from, to, poison, "USD").expectStatus(500);
		}
		finally {
			jdbc.sql("DROP TRIGGER test_fail_credit ON journal_entries").update();
			jdbc.sql("DROP FUNCTION test_fail_credit()").update();
		}

		assertThat(transferCount(key)).isZero();
		assertThat(api.balance(from)).isEqualTo(10_000);
		assertThat(api.balance(to)).isZero();

		api.transfer(key, from, to, poison, "USD").expectStatus(201);
		assertThat(api.balance(from)).isEqualTo(10_000 - poison);
	}

	/**
	 * F6. A to B, B to A and A to C at the same time, many times over. Every transfer posts, and
	 * none needed a deadlock retry. LockOrderIT shows the SQL-level reason.
	 */
	@Test
	void sharedAccountsDoNotDeadlock() throws Exception {
		UUID a = fundedCustomer(1_000_000);
		UUID b = fundedCustomer(1_000_000);
		UUID c = fundedCustomer(1_000_000);
		UUID[][] routes = { { a, b }, { b, a }, { a, c }, { c, a } };
		double deadlocksBefore = retries("deadlock");
		double lockTimeoutsBefore = retries("lock_timeout");
		double statementTimeoutsBefore = retries("statement_timeout");

		List<Response> responses = new ArrayList<>();
		try (ExecutorService pool = Executors.newFixedThreadPool(12)) {
			List<Future<Response>> futures = new ArrayList<>();
			for (int i = 0; i < 240; i++) {
				UUID[] route = routes[i % routes.length];
				futures.add(pool.submit(() -> api.transfer(LedgerApi.newKey(), route[0], route[1], 100, "USD")));
			}
			for (Future<Response> future : futures) {
				responses.add(future.get());
			}
		}

		assertThat(responses).allSatisfy(r -> assertThat(r.status()).as(r.body()).isEqualTo(201));
		assertThat(retries("deadlock")).isEqualTo(deadlocksBefore);
		assertThat(retries("lock_timeout")).isEqualTo(lockTimeoutsBefore);
		assertThat(retries("statement_timeout")).isEqualTo(statementTimeoutsBefore);
		assertThat(api.balance(a) + api.balance(b) + api.balance(c)).isEqualTo(3_000_000);
		assertThat(LedgerChecks.violations(jdbc)).isEmpty();
	}

	private double retries(String reason) {
		Counter counter = metrics.find("ledger.transfer.retries").tag("reason", reason).counter();
		return counter == null ? 0 : counter.count();
	}
}
