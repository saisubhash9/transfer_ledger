package io.github.saisubhash9.statements.fault;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * One-shot fault hooks for crash tests (DESIGN.md section 7). Off unless armed.
 *
 * <p>{@code statements.fault=consumer-after-commit} arms the hook once at startup. With the default action,
 * {@code halt}, the JVM stops at once: no shutdown hooks, no finally blocks, like kill -9. Tests use
 * {@code statements.fault-action=throw} and arm hooks per test, so the test JVM survives.
 */
@Component
public class Faults {

	private static final Logger log = LoggerFactory.getLogger(Faults.class);

	private final Map<String, AtomicInteger> armed = new ConcurrentHashMap<>();
	private final boolean halt;
	private final MeterRegistry metrics;

	Faults(@Value("${statements.fault:}") String spec, @Value("${statements.fault-action:halt}") String action,
			MeterRegistry metrics) {
		if (!action.equals("halt") && !action.equals("throw")) {
			throw new IllegalArgumentException("statements.fault-action must be halt or throw, not " + action);
		}
		this.halt = action.equals("halt");
		this.metrics = metrics;
		if (!spec.isBlank()) {
			String[] parts = spec.split(":");
			arm(parts[0], parts.length > 1 ? Integer.parseInt(parts[1]) : 1);
		}
	}

	/** The next {@code times} calls to {@link #fire} at this point crash. */
	public void arm(String point, int times) {
		armed.put(point, new AtomicInteger(times));
	}

	public void disarmAll() {
		armed.clear();
	}

	public void fire(String point) {
		AtomicInteger left = armed.get(point);
		if (left == null || left.getAndDecrement() <= 0) {
			return;
		}
		metrics.counter("statements.faults.fired", "point", point).increment();
		log.warn("fault {} fired", point);
		if (halt) {
			Runtime.getRuntime().halt(137);
		}
		throw new SimulatedCrash(point);
	}

	public double firedCount(String point) {
		var counter = metrics.find("statements.faults.fired").tag("point", point).counter();
		return counter == null ? 0 : counter.count();
	}
}
