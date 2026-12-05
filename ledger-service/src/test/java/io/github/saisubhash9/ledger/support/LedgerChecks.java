package io.github.saisubhash9.ledger.support;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.springframework.jdbc.core.simple.JdbcClient;

/** Runs bench/check.sql, the same file you can run by hand with psql. */
public final class LedgerChecks {

	// Maven runs tests from the module directory, ledger-service/.
	private static final Path CHECK_SQL = Path.of("..", "bench", "check.sql");

	private LedgerChecks() {
	}

	/** Each string is one violation. An empty list means every invariant holds. */
	public static List<String> violations(JdbcClient jdbc) {
		String sql;
		try {
			sql = Files.readString(CHECK_SQL).strip();
		}
		catch (IOException e) {
			throw new IllegalStateException("cannot read " + CHECK_SQL.toAbsolutePath(), e);
		}
		if (sql.endsWith(";")) {
			sql = sql.substring(0, sql.length() - 1);
		}
		return jdbc.sql(sql).query((rs, row) -> rs.getString(1) + ": " + rs.getString(2)).list();
	}
}
