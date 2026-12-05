package io.github.saisubhash9.ledger.transfer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import io.github.saisubhash9.ledger.support.IntegrationTest;
import io.github.saisubhash9.ledger.support.LedgerApi.Response;
import io.github.saisubhash9.ledger.support.LedgerChecks;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A seeded random run: many small transfers between a few accounts, from many threads, with a
 * quarter of them sent twice at the same moment. Afterwards bench/check.sql must find nothing,
 * and every key must map to exactly one stored transfer whose outcome matches what the client saw.
 *
 * <p>The seed fixes which transfers are generated. Thread timing still varies between runs, which
 * is the point: the invariants must hold for every interleaving, not one lucky order.
 */
class RandomTransfersIT extends IntegrationTest {

	private static final long SEED = 42;
	private static final int ACCOUNTS = 8;
	private static final int TRANSFERS = 400;

	private record Planned(String key, UUID from, UUID to, long amount, boolean sendTwice) {
	}

	@Test
	void invariantsHoldUnderConcurrentRetries() throws Exception {
		Random random = new Random(SEED);
		List<UUID> accounts = new ArrayList<>();
		for (int i = 0; i < ACCOUNTS; i++) {
			accounts.add(fundedCustomer(5_000 + random.nextInt(5_000)));
		}
		String run = UUID.randomUUID().toString().substring(0, 8);
		List<Planned> plan = new ArrayList<>();
		for (int i = 0; i < TRANSFERS; i++) {
			int from = random.nextInt(ACCOUNTS);
			int to = (from + 1 + random.nextInt(ACCOUNTS - 1)) % ACCOUNTS;
			plan.add(new Planned("random-" + run + "-" + i, accounts.get(from), accounts.get(to),
					1 + random.nextInt(3_000), random.nextInt(4) == 0));
		}

		Map<String, List<Future<Response>>> sent = new HashMap<>();
		try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
			for (Planned p : plan) {
				int copies = p.sendTwice() ? 2 : 1;
				for (int copy = 0; copy < copies; copy++) {
					sent.computeIfAbsent(p.key(), k -> new ArrayList<>())
						.add(pool.submit(() -> api.transfer(p.key(), p.from(), p.to(), p.amount(), "USD")));
				}
			}
		}

		int posted = 0;
		for (Planned p : plan) {
			List<Response> responses = new ArrayList<>();
			for (Future<Response> future : sent.get(p.key())) {
				responses.add(future.get());
			}
			Response first = responses.getFirst();
			assertThat(first.status()).as(first.body()).isIn(201, 422);
			assertThat(responses).extracting(Response::body).containsOnly(first.body());
			assertThat(transferCount(p.key())).isEqualTo(1);
			String stored = jdbc.sql("SELECT status FROM transfers WHERE idempotency_key = :key")
				.param("key", p.key())
				.query(String.class)
				.single();
			assertThat(stored).isEqualTo(first.status() == 201 ? "posted" : "rejected");
			posted += first.status() == 201 ? 1 : 0;
		}

		assertThat(posted).as("the run should post most transfers, not reject them all").isGreaterThan(TRANSFERS / 2);
		assertThat(LedgerChecks.violations(jdbc)).isEmpty();
	}
}
