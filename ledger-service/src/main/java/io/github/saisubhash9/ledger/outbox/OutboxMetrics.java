package io.github.saisubhash9.ledger.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Outbox health, read from the table at scrape time. Growing pending age means the relay is stuck. */
@Component
class OutboxMetrics implements MeterBinder {

	private final JdbcClient jdbc;

	OutboxMetrics(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	@Override
	public void bindTo(MeterRegistry registry) {
		Gauge.builder("ledger.outbox.pending", () -> query(
				"SELECT count(*) FROM outbox WHERE published_at IS NULL AND failed_at IS NULL"))
			.description("rows waiting for the relay")
			.register(registry);
		Gauge.builder("ledger.outbox.oldest.age.seconds", () -> query("""
				SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)
				  FROM outbox WHERE published_at IS NULL AND failed_at IS NULL"""))
			.description("age of the oldest unpublished row")
			.register(registry);
		Gauge.builder("ledger.outbox.failed", () -> query("SELECT count(*) FROM outbox WHERE failed_at IS NOT NULL"))
			.description("quarantined rows; anything above zero is drift until repaired")
			.register(registry);
	}

	private double query(String sql) {
		try {
			return jdbc.sql(sql).query(Double.class).single();
		}
		catch (RuntimeException e) {
			return Double.NaN;
		}
	}
}
