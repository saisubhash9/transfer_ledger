package io.github.saisubhash9.statements.api;

import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Statements are eventually consistent: they show what this service has applied so far. {@code asOf}
 * is the time of the newest applied event, so a caller can tell how fresh the answer is.
 */
@RestController
@RequestMapping("/accounts/{accountId}")
class StatementController {

	private final JdbcClient jdbc;

	StatementController(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	record Line(long entryId, UUID transferId, long amountMinor, long balanceAfterMinor, Instant postedAt) {
	}

	/** {@code nextAfterEntryId} is set when there may be more: pass it back as {@code afterEntryId}. */
	record Statement(UUID accountId, List<Line> lines, Long nextAfterEntryId, Instant asOf) {
	}

	record DailyTotal(LocalDate day, long debitsMinor, long creditsMinor, int entryCount) {
	}

	/** Keyset pagination: "entries after this id". Unlike OFFSET, it stays fast on page 1,000. */
	@GetMapping("/statement")
	Statement statement(@PathVariable UUID accountId, @RequestParam(defaultValue = "0") long afterEntryId,
			@RequestParam(defaultValue = "100") int limit) {
		if (limit < 1 || limit > 500) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit must be between 1 and 500");
		}
		List<Line> lines = jdbc.sql("""
				SELECT entry_id, transfer_id, amount_minor, balance_after_minor, posted_at
				  FROM statement_lines
				 WHERE account_id = :accountId AND entry_id > :after
				 ORDER BY entry_id
				 LIMIT :limit""")
			.param("accountId", accountId)
			.param("after", afterEntryId)
			.param("limit", limit)
			.query((rs, n) -> new Line(rs.getLong("entry_id"), rs.getObject("transfer_id", UUID.class),
					rs.getLong("amount_minor"), rs.getLong("balance_after_minor"),
					rs.getObject("posted_at", OffsetDateTime.class).toInstant()))
			.list();
		Long next = lines.size() == limit ? lines.getLast().entryId() : null;
		OffsetDateTime asOf = jdbc.sql("SELECT max(applied_at) FROM inbox")
			.query((rs, n) -> rs.getObject(1, OffsetDateTime.class))
			.single();
		return new Statement(accountId, lines, next, asOf == null ? null : asOf.toInstant());
	}

	@GetMapping("/daily-totals")
	List<DailyTotal> dailyTotals(@PathVariable UUID accountId) {
		return jdbc.sql("""
				SELECT day, debits_minor, credits_minor, entry_count
				  FROM daily_totals
				 WHERE account_id = :accountId
				 ORDER BY day""")
			.param("accountId", accountId)
			.query((rs, n) -> new DailyTotal(rs.getObject("day", LocalDate.class), rs.getLong("debits_minor"),
					rs.getLong("credits_minor"), rs.getInt("entry_count")))
			.list();
	}
}
