package io.github.saisubhash9.ledger.outbox;

import io.github.saisubhash9.ledger.fault.SimulatedCrash;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * The relay process: run the app with the {@code relay} profile. One instance only (DESIGN.md
 * section 5). The API process does not run this loop, so a relay crash never takes the API down.
 */
@Component
@Profile("relay")
class RelayRunner implements SmartLifecycle {

	private static final Logger log = LoggerFactory.getLogger(RelayRunner.class);
	private static final long IDLE_MS = 50;
	private static final long MAX_BACKOFF_MS = 5_000;

	private final OutboxRelay relay;
	private volatile boolean running;
	private Thread thread;

	RelayRunner(OutboxRelay relay) {
		this.relay = relay;
	}

	@Override
	public void start() {
		running = true;
		thread = Thread.ofPlatform().name("outbox-relay").start(this::loop);
		log.info("outbox relay started");
	}

	@Override
	public void stop() {
		running = false;
		if (thread != null) {
			thread.interrupt();
			try {
				thread.join(5_000);
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
	}

	@Override
	public boolean isRunning() {
		return running;
	}

	private void loop() {
		long backoffMs = 0;
		while (running) {
			try {
				OutboxRelay.BatchResult result = relay.publishBatch();
				if (result.brokerUnavailable()) {
					backoffMs = nextBackoff(backoffMs);
					log.warn("Kafka unavailable, retrying in {} ms", backoffMs);
					sleep(backoffMs);
				}
				else {
					backoffMs = 0;
					if (result.read() == 0) {
						sleep(IDLE_MS);
					}
				}
			}
			catch (SimulatedCrash e) {
				log.warn("relay stopped: {}", e.getMessage());
				running = false;
			}
			catch (RuntimeException e) {
				// The database is down, most likely. Nothing was marked, so nothing is lost.
				backoffMs = nextBackoff(backoffMs);
				log.warn("relay batch failed, retrying in {} ms: {}", backoffMs, e.toString());
				sleep(backoffMs);
			}
		}
	}

	private static long nextBackoff(long current) {
		return current == 0 ? 100 : Math.min(current * 2, MAX_BACKOFF_MS);
	}

	private void sleep(long ms) {
		try {
			Thread.sleep(ms);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			running = false;
		}
	}
}
