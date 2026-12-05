package io.github.saisubhash9.ledger.transfer;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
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

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The same guarantees with ledger.posting.isolation=serializable: no explicit row locks, Postgres
 * aborts conflicting transactions (40001) and the service retries them. Correct, but it pays in
 * retries, which these tests make visible. The benchmark measures how much.
 */
@TestPropertySource(properties = "ledger.posting.isolation=serializable")
class SerializableIT extends IntegrationTest {

	@Autowired
	private MeterRegistry metrics;

	@Test
	void concurrentDebitsNeverOverdraw() throws Exception {
		UUID from = fundedCustomer(1_000);
		UUID to = fundedCustomer(0);

		List<Response> responses = concurrently(20, i -> api.transferUntilFinal(LedgerApi.newKey(), from, to, 100, "USD"));

		assertThat(responses).filteredOn(r -> r.status() == 201).hasSize(10);
		assertThat(responses).filteredOn(r -> r.status() == 422).hasSize(10);
		assertThat(api.balance(from)).isZero();
		assertThat(LedgerChecks.violations(jdbc)).isEmpty();
	}

	@Test
	void concurrentDuplicatesPostOnce() throws Exception {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		String key = LedgerApi.newKey();

		List<Response> responses = concurrently(20, i -> api.transferUntilFinal(key, from, to, 1_000, "USD"));

		assertThat(responses).extracting(Response::status).containsOnly(201);
		assertThat(responses).extracting(Response::body).containsOnly(responses.getFirst().body());
		assertThat(transferCount(key)).isEqualTo(1);
		assertThat(api.balance(from)).isEqualTo(9_000);
	}

	/** Contention on three accounts: everything posts in the end, and conflicts really happened. */
	@Test
	void sharedAccountsConflictAndRetry() throws Exception {
		UUID a = fundedCustomer(1_000_000);
		UUID b = fundedCustomer(1_000_000);
		UUID c = fundedCustomer(1_000_000);
		UUID[][] routes = { { a, b }, { b, a }, { a, c }, { c, a } };
		double conflictsBefore = retries("serialization");

		List<Response> responses = concurrently(240, i -> {
			UUID[] route = routes[i % routes.length];
			return api.transferUntilFinal(LedgerApi.newKey(), route[0], route[1], 100, "USD");
		});

		assertThat(responses).allSatisfy(r -> assertThat(r.status()).as(r.body()).isEqualTo(201));
		assertThat(retries("serialization")).as("SERIALIZABLE aborted some attempts").isGreaterThan(conflictsBefore);
		assertThat(api.balance(a) + api.balance(b) + api.balance(c)).isEqualTo(3_000_000);
		assertThat(LedgerChecks.violations(jdbc)).isEmpty();
	}

	private interface Call {
		Response run(int i) throws Exception;
	}

	private static List<Response> concurrently(int count, Call call) throws Exception {
		CountDownLatch start = new CountDownLatch(1);
		List<Response> responses = new ArrayList<>();
		try (ExecutorService pool = Executors.newFixedThreadPool(Math.min(count, 12))) {
			List<Future<Response>> futures = new ArrayList<>();
			for (int i = 0; i < count; i++) {
				int n = i;
				futures.add(pool.submit(() -> {
					start.await();
					return call.run(n);
				}));
			}
			start.countDown();
			for (Future<Response> future : futures) {
				responses.add(future.get());
			}
		}
		return responses;
	}

	private double retries(String reason) {
		return metrics.find("ledger.transfer.retries").tag("reason", reason).counters().stream()
			.mapToDouble(Counter::count)
			.sum();
	}
}
