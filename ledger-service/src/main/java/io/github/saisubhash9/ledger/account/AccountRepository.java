package io.github.saisubhash9.ledger.account;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class AccountRepository {

	private final JdbcClient jdbc;

	public AccountRepository(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	/** New accounts start at zero. Money only arrives through a transfer, so the journal explains every balance. */
	public Account create(String kind, String currency) {
		return jdbc.sql("""
				INSERT INTO accounts (id, kind, currency)
				VALUES (:id, :kind, :currency)
				RETURNING id, kind, currency, balance_minor, created_at""")
			.param("id", UUID.randomUUID())
			.param("kind", kind)
			.param("currency", currency)
			.query(AccountRepository::map)
			.single();
	}

	public Optional<Account> find(UUID id) {
		return jdbc.sql("SELECT id, kind, currency, balance_minor, created_at FROM accounts WHERE id = :id")
			.param("id", id)
			.query(AccountRepository::map)
			.optional();
	}

	private static Account map(ResultSet rs, int row) throws SQLException {
		return new Account(
				rs.getObject("id", UUID.class),
				rs.getString("kind"),
				rs.getString("currency"),
				rs.getLong("balance_minor"),
				rs.getObject("created_at", OffsetDateTime.class).toInstant());
	}
}
