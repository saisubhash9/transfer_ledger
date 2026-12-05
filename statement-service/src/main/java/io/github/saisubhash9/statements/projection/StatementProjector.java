package io.github.saisubhash9.statements.projection;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import io.github.saisubhash9.statements.event.TransferPosted;
import io.github.saisubhash9.statements.fault.Faults;
import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Applies one event to the read model, exactly once per event_id (DESIGN.md section 6).
 *
 * <p>The inbox row, the statement lines and the counters commit together, in one transaction.
 * Kafka's offset is committed only after that. So the two crash windows are both safe:
 * before the DB commit nothing was applied, and after it the redelivery finds the inbox row.
 */
@Component
public class StatementProjector {

	public static final String BEFORE_COMMIT = "consumer-before-commit";
	public static final String AFTER_COMMIT = "consumer-after-commit";

	private final JdbcClient jdbc;
	private final TransactionTemplate tx;
	private final Faults faults;
	private final MeterRegistry metrics;

	StatementProjector(JdbcClient jdbc, TransactionTemplate tx, Faults faults, MeterRegistry metrics) {
		this.jdbc = jdbc;
		this.tx = tx;
		this.faults = faults;
		this.metrics = metrics;
	}

	/** Returns false when this event_id was applied before: a duplicate delivery, skipped. */
	public boolean apply(TransferPosted event) {
		boolean applied = Boolean.TRUE.equals(tx.execute(status -> {
			jdbc.sql("SET LOCAL lock_timeout = '2s'").update();
			int claimed = jdbc.sql("INSERT INTO inbox (event_id) VALUES (:id) ON CONFLICT DO NOTHING")
				.param("id", event.eventId())
				.update();
			if (claimed == 0) {
				return false;
			}
			LocalDate day = event.postedAt().atOffset(ZoneOffset.UTC).toLocalDate();
			for (TransferPosted.Entry entry : event.entries()) {
				insertLine(event, entry);
				addToDailyTotals(entry, day);
			}
			faults.fire(BEFORE_COMMIT);
			return true;
		}));

		if (applied) {
			metrics.counter("statements.applied").increment();
			faults.fire(AFTER_COMMIT);
		}
		else {
			metrics.counter("statements.duplicates.skipped").increment();
		}
		return applied;
	}

	private void insertLine(TransferPosted event, TransferPosted.Entry entry) {
		jdbc.sql("""
				INSERT INTO statement_lines (entry_id, account_id, transfer_id, amount_minor, balance_after_minor, posted_at)
				VALUES (:entryId, :accountId, :transferId, :amount, :balanceAfter, :postedAt)""")
			.param("entryId", entry.entryId())
			.param("accountId", entry.accountId())
			.param("transferId", event.transferId())
			.param("amount", entry.amountMinor())
			.param("balanceAfter", entry.balanceAfterMinor())
			.param("postedAt", OffsetDateTime.ofInstant(event.postedAt(), ZoneOffset.UTC))
			.update();
	}

	private void addToDailyTotals(TransferPosted.Entry entry, LocalDate day) {
		long amount = entry.amountMinor();
		jdbc.sql("""
				INSERT INTO daily_totals (account_id, day, debits_minor, credits_minor, entry_count)
				VALUES (:accountId, :day, :debit, :credit, 1)
				ON CONFLICT (account_id, day) DO UPDATE
				   SET debits_minor  = daily_totals.debits_minor  + EXCLUDED.debits_minor,
				       credits_minor = daily_totals.credits_minor + EXCLUDED.credits_minor,
				       entry_count   = daily_totals.entry_count   + 1""")
			.param("accountId", entry.accountId())
			.param("day", day)
			.param("debit", amount < 0 ? -amount : 0)
			.param("credit", amount > 0 ? amount : 0)
			.update();
	}
}
