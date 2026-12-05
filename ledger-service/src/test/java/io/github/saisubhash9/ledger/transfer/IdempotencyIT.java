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
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** F1 to F4 in docs/DESIGN.md section 7: a key takes effect at most once. */
class IdempotencyIT extends IntegrationTest {

	@Test
	void retryAfterCommitReplays() {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		String key = LedgerApi.newKey();

		Response first = api.transfer(key, from, to, 2_500, "USD").expectStatus(201);
		Response retry = api.transfer(key, from, to, 2_500, "USD").expectStatus(201);

		assertThat(first.replayed()).isFalse();
		assertThat(retry.replayed()).isTrue();
		assertThat(retry.body()).isEqualTo(first.body());
		assertThat(api.balance(from)).isEqualTo(7_500);
		assertThat(transferCount(key)).isEqualTo(1);
	}

	@Test
	void concurrentDuplicatesPostOnce() throws Exception {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		String key = LedgerApi.newKey();
		int threads = 20;
		CountDownLatch start = new CountDownLatch(1);

		List<Response> responses = new ArrayList<>();
		try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
			List<Future<Response>> futures = new ArrayList<>();
			for (int i = 0; i < threads; i++) {
				futures.add(pool.submit(() -> {
					start.await();
					return api.transfer(key, from, to, 1_000, "USD");
				}));
			}
			start.countDown();
			for (Future<Response> future : futures) {
				responses.add(future.get());
			}
		}

		assertThat(responses).allSatisfy(r -> assertThat(r.status()).isEqualTo(201));
		assertThat(responses).extracting(Response::body).containsOnly(responses.getFirst().body());
		assertThat(responses).filteredOn(r -> !r.replayed()).hasSize(1);
		assertThat(api.balance(from)).isEqualTo(9_000);
		assertThat(api.balance(to)).isEqualTo(1_000);
		assertThat(transferCount(key)).isEqualTo(1);
	}

	@Test
	void keyReusedWithDifferentBodyIsRejected() {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		UUID other = fundedCustomer(0);
		String key = LedgerApi.newKey();
		api.transfer(key, from, to, 1_000, "USD").expectStatus(201);

		Response differentAmount = api.transfer(key, from, to, 2_000, "USD").expectStatus(409);
		api.transfer(key, from, other, 1_000, "USD").expectStatus(409);

		assertThat(differentAmount.json().get("code").asString()).isEqualTo("idempotency_key_reused");
		assertThat(api.balance(from)).isEqualTo(9_000);
		assertThat(api.balance(other)).isZero();
	}

	@Test
	void invalidRequestsDoNotConsumeTheKey() {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);
		UUID euroAccount = api.createAccount("customer", "EUR");
		String key = LedgerApi.newKey();

		api.transfer(key, from, to, 0, "USD").expectStatus(400);
		api.transfer(key, from, from, 1_000, "USD").expectStatus(400);
		api.transfer(key, from, UUID.randomUUID(), 1_000, "USD").expectStatus(404);
		api.transfer(key, from, euroAccount, 1_000, "USD").expectStatus(422);
		assertThat(transferCount(key)).isZero();

		Response valid = api.transfer(key, from, to, 1_000, "USD").expectStatus(201);
		assertThat(valid.replayed()).isFalse();
	}

	@Test
	void badKeysAreRejectedBeforeAnyWork() {
		UUID from = fundedCustomer(10_000);
		UUID to = fundedCustomer(0);

		api.transfer(null, from, to, 1_000, "USD").expectStatus(400);
		api.transfer("short", from, to, 1_000, "USD").expectStatus(400);
		api.transfer("has a space", from, to, 1_000, "USD").expectStatus(400);
		api.transfer("x".repeat(129), from, to, 1_000, "USD").expectStatus(400);
		assertThat(api.balance(from)).isEqualTo(10_000);
	}

	@Test
	void insufficientFundsIsStickyForThatKey() {
		UUID from = fundedCustomer(1_000);
		UUID to = fundedCustomer(0);
		String key = LedgerApi.newKey();

		Response rejected = api.transfer(key, from, to, 5_000, "USD").expectStatus(422);
		assertThat(rejected.json().get("status").asString()).isEqualTo("rejected");
		assertThat(rejected.json().get("rejectReason").asString()).isEqualTo("insufficient_funds");
		assertThat(rejected.json().get("entries").size()).isZero();

		UUID external = api.createAccount("external", "USD");
		api.transfer(LedgerApi.newKey(), external, from, 10_000, "USD").expectStatus(201);

		// Same key after funding: still the stored 422, as a card decline would be.
		Response retry = api.transfer(key, from, to, 5_000, "USD").expectStatus(422);
		assertThat(retry.replayed()).isTrue();
		assertThat(retry.body()).isEqualTo(rejected.body());

		// A new key is a new request.
		api.transfer(LedgerApi.newKey(), from, to, 5_000, "USD").expectStatus(201);
		assertThat(api.balance(from)).isEqualTo(6_000);
	}
}
