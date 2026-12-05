package io.github.saisubhash9.ledger.transfer;

import java.security.MessageDigest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;

import io.github.saisubhash9.ledger.outbox.OutboxWriter;
import io.github.saisubhash9.ledger.web.ApiException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Posts a transfer at most once per idempotency key. The step numbers match docs/DESIGN.md section 4.
 *
 * <p>The retry loop lives outside the transaction on purpose. After a deadlock or a lock timeout,
 * Postgres has already aborted the transaction, so the only safe retry is a new one from step 1.
 * That is also why this class uses a TransactionTemplate rather than @Transactional: the loop and
 * the transaction are in the same class, and a self-call would skip the @Transactional proxy.
 */
@Service
public class TransferService {

	static final int MAX_ATTEMPTS = 3;

	/** Visible ASCII only: no spaces, and Java's length matches Postgres's length(). */
	private static final Pattern KEY = Pattern.compile("[\\x21-\\x7E]{8,128}");

	private final JdbcClient jdbc;
	private final TransactionTemplate tx;
	private final TransferReader reader;
	private final OutboxWriter outbox;
	private final MeterRegistry metrics;
	private final PostingIsolation isolation;

	TransferService(JdbcClient jdbc, PlatformTransactionManager transactionManager, TransferReader reader,
			OutboxWriter outbox, MeterRegistry metrics,
			@Value("${ledger.posting.isolation:row-locks}") String isolation) {
		this.jdbc = jdbc;
		this.isolation = PostingIsolation.parse(isolation);
		this.tx = new TransactionTemplate(transactionManager);
		this.tx.setIsolationLevel(this.isolation.isolationLevel);
		this.reader = reader;
		this.outbox = outbox;
		this.metrics = metrics;
	}

	/** Times every call by outcome: posted, rejected, replayed, or the error code (busy, invalid_request…). */
	public TransferResult post(String idempotencyKey, TransferRequest request) {
		Timer.Sample sample = Timer.start(metrics);
		String outcome = "error";
		try {
			TransferResult result = postWithRetries(idempotencyKey, request);
			outcome = result.replayed() ? "replayed" : result.transfer().status();
			return result;
		}
		catch (ApiException e) {
			outcome = e.code();
			throw e;
		}
		finally {
			sample.stop(metrics.timer("ledger.transfer", "outcome", outcome, "isolation", isolation.tag()));
		}
	}

	private TransferResult postWithRetries(String idempotencyKey, TransferRequest request) {
		validate(idempotencyKey, request);
		byte[] hash = request.hash();

		for (int attempt = 1;; attempt++) {
			try {
				Optional<TransferResult> earlier = replay(idempotencyKey, hash);
				if (earlier.isPresent()) {
					return earlier.get();
				}
				TransferResponse posted = tx.execute(status -> postOnce(idempotencyKey, hash, request, status));
				if (posted != null) {
					return new TransferResult(posted, false);
				}
				// 2c lost the race: a request with this key committed while we waited on the locks.
				// Our transaction rolled back, and the winner's row is visible now.
				return replay(idempotencyKey, hash).orElseThrow();
			}
			catch (DataAccessException | TransactionException e) {
				String reason = RetryableErrors.reason(e).orElseThrow(() -> e);
				metrics.counter("ledger.transfer.retries", "reason", reason).increment();
				if (attempt == MAX_ATTEMPTS) {
					throw ApiException.busy("the accounts are busy, retry with the same Idempotency-Key");
				}
				backoff(attempt);
			}
		}
	}

	/** Step 0. Runs before any database work, so a bad request never claims its key. */
	private static void validate(String idempotencyKey, TransferRequest request) {
		if (!KEY.matcher(idempotencyKey).matches()) {
			throw ApiException.badRequest("Idempotency-Key must be 8 to 128 visible ASCII characters");
		}
		if (request.fromAccountId().equals(request.toAccountId())) {
			throw ApiException.badRequest("fromAccountId and toAccountId must be different accounts");
		}
	}

	/** Step 1. Same key and same body: return the stored answer. Same key, different body: 409. */
	private Optional<TransferResult> replay(String idempotencyKey, byte[] hash) {
		return reader.findByKey(idempotencyKey).map(stored -> {
			if (!MessageDigest.isEqual(stored.requestHash(), hash)) {
				throw ApiException.conflict("idempotency_key_reused",
						"this Idempotency-Key was already used for a different request");
			}
			metrics.counter("ledger.replays").increment();
			return new TransferResult(stored.response(), true);
		});
	}

	/** Step 2, inside one transaction. Returns null if another request claimed the key first. */
	private TransferResponse postOnce(String idempotencyKey, byte[] hash, TransferRequest request,
			TransactionStatus status) {
		// Fail fast instead of queueing forever behind a hot account. SET LOCAL ends with the transaction.
		jdbc.sql("SET LOCAL lock_timeout = '2s'").update();
		jdbc.sql("SET LOCAL statement_timeout = '5s'").update();

		// 2a. Lock both accounts, in id order, before inserting anything that references them.
		// NO KEY UPDATE, not UPDATE: it does not conflict with the KEY SHARE locks that
		// foreign-key checks take, which is what made revision 1 deadlock.
		// In SERIALIZABLE mode there is no lock clause: Postgres tracks the read instead.
		List<LockedAccount> locked = jdbc.sql("""
				SELECT id, kind, currency, balance_minor
				  FROM accounts
				 WHERE id IN (:from, :to)
				 ORDER BY id""" + isolation.lockClause)
			.param("from", request.fromAccountId())
			.param("to", request.toAccountId())
			.query(LockedAccount::map)
			.list();
		if (locked.size() < 2) {
			throw ApiException.notFound("one or both accounts do not exist");
		}
		LockedAccount from = find(locked, request.fromAccountId());
		LockedAccount to = find(locked, request.toAccountId());
		if (!from.currency().equals(request.currency()) || !to.currency().equals(request.currency())) {
			throw ApiException.unprocessable("currency_mismatch",
					"both accounts must hold " + request.currency() + ", the transfer currency");
		}

		// 2b. Decide the outcome while holding the locks, so the balance cannot change underneath.
		long amount = request.amountMinor();
		boolean insufficient = from.isCustomer() && from.balanceMinor() < amount;

		// 2c. Claim the key. The row is final when inserted: transfers are never updated.
		UUID id = UUID.randomUUID();
		Optional<UUID> claimed = jdbc.sql("""
				INSERT INTO transfers (id, idempotency_key, request_hash, from_account_id, to_account_id,
				                       amount_minor, currency, status, reject_reason)
				VALUES (:id, :key, :hash, :from, :to, :amount, :currency, :status, :reason)
				ON CONFLICT (idempotency_key) DO NOTHING
				RETURNING id""")
			.param("id", id)
			.param("key", idempotencyKey)
			.param("hash", hash)
			.param("from", from.id())
			.param("to", to.id())
			.param("amount", amount)
			.param("currency", request.currency())
			.param("status", insufficient ? "rejected" : "posted")
			.param("reason", insufficient ? "insufficient_funds" : null)
			.query((rs, row) -> rs.getObject(1, UUID.class))
			.optional();
		if (claimed.isEmpty()) {
			status.setRollbackOnly();
			return null;
		}

		// 2d. Move the money: two balance updates and two journal entries, in this transaction.
		// A rejection commits only the transfer row, so a retry gets the same 422.
		if (insufficient) {
			return reader.findById(id).orElseThrow();
		}
		// Update in the same id order as the SELECT, so SERIALIZABLE mode cannot deadlock here either.
		long fromAfter = 0;
		long toAfter = 0;
		for (LockedAccount account : locked) {
			if (account.id().equals(from.id())) {
				fromAfter = adjustBalance(from.id(), -amount);
			}
			else {
				toAfter = adjustBalance(to.id(), amount);
			}
		}
		insertEntry(id, from.id(), -amount, fromAfter);
		insertEntry(id, to.id(), amount, toAfter);
		TransferResponse posted = reader.findById(id).orElseThrow();

		// 2e. The event, in the same transaction: it exists if and only if the transfer does (G5).
		TransferPostedEvent event = TransferPostedEvent.of(posted);
		outbox.append(event.eventId(), TransferPostedEvent.TYPE, posted.id(), event);
		return posted;
	}

	private long adjustBalance(UUID accountId, long delta) {
		return jdbc.sql("""
				UPDATE accounts
				   SET balance_minor = balance_minor + :delta
				 WHERE id = :id
				RETURNING balance_minor""")
			.param("delta", delta)
			.param("id", accountId)
			.query(Long.class)
			.single();
	}

	private void insertEntry(UUID transferId, UUID accountId, long amount, long balanceAfter) {
		jdbc.sql("""
				INSERT INTO journal_entries (transfer_id, account_id, amount_minor, balance_after_minor)
				VALUES (:transfer, :account, :amount, :after)""")
			.param("transfer", transferId)
			.param("account", accountId)
			.param("amount", amount)
			.param("after", balanceAfter)
			.update();
	}

	/** Full jitter: sleep a random time up to 40 ms, then 80 ms, so retries do not collide again. */
	private static void backoff(int attempt) {
		try {
			Thread.sleep(ThreadLocalRandom.current().nextLong((20L << attempt) + 1));
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw ApiException.busy("interrupted while waiting to retry");
		}
	}

	private static LockedAccount find(List<LockedAccount> accounts, UUID id) {
		return accounts.stream().filter(a -> a.id().equals(id)).findFirst().orElseThrow();
	}

	private record LockedAccount(UUID id, String kind, String currency, long balanceMinor) {

		boolean isCustomer() {
			return "customer".equals(kind);
		}

		static LockedAccount map(ResultSet rs, int row) throws SQLException {
			return new LockedAccount(rs.getObject("id", UUID.class), rs.getString("kind"),
					rs.getString("currency"), rs.getLong("balance_minor"));
		}
	}
}
