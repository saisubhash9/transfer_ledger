package io.github.saisubhash9.ledger.transfer;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Reads a transfer and its entries. Joins the caller's transaction when there is one. */
@Component
class TransferReader {

	private static final String COLUMNS = """
			id, request_hash, status, reject_reason, from_account_id, to_account_id,
			amount_minor, currency, created_at""";

	private final JdbcClient jdbc;

	TransferReader(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	/** A stored transfer together with the hash of the request that created it. */
	record Stored(byte[] requestHash, TransferResponse response) {
	}

	Optional<TransferResponse> findById(UUID id) {
		return jdbc.sql("SELECT " + COLUMNS + " FROM transfers WHERE id = :id")
			.param("id", id)
			.query(TransferReader::mapRow)
			.optional()
			.map(this::withEntries)
			.map(Stored::response);
	}

	Optional<Stored> findByKey(String idempotencyKey) {
		return jdbc.sql("SELECT " + COLUMNS + " FROM transfers WHERE idempotency_key = :key")
			.param("key", idempotencyKey)
			.query(TransferReader::mapRow)
			.optional()
			.map(this::withEntries);
	}

	/** Maps the transfer row alone. Its entries are loaded after the result set is closed. */
	private static Stored mapRow(ResultSet rs, int row) throws SQLException {
		TransferResponse response = new TransferResponse(
				rs.getObject("id", UUID.class),
				rs.getString("status"),
				rs.getString("reject_reason"),
				rs.getObject("from_account_id", UUID.class),
				rs.getObject("to_account_id", UUID.class),
				rs.getLong("amount_minor"),
				rs.getString("currency"),
				rs.getObject("created_at", OffsetDateTime.class).toInstant(),
				List.of());
		return new Stored(rs.getBytes("request_hash"), response);
	}

	private Stored withEntries(Stored stored) {
		TransferResponse t = stored.response();
		TransferResponse complete = new TransferResponse(t.id(), t.status(), t.rejectReason(), t.fromAccountId(),
				t.toAccountId(), t.amountMinor(), t.currency(), t.createdAt(), entries(t.id()));
		return new Stored(stored.requestHash(), complete);
	}

	private List<TransferResponse.Entry> entries(UUID transferId) {
		return jdbc.sql("""
				SELECT id, account_id, amount_minor, balance_after_minor
				  FROM journal_entries
				 WHERE transfer_id = :id
				 ORDER BY id""")
			.param("id", transferId)
			.query((rs, row) -> new TransferResponse.Entry(
					rs.getLong("id"),
					rs.getObject("account_id", UUID.class),
					rs.getLong("amount_minor"),
					rs.getLong("balance_after_minor")))
			.list();
	}
}
