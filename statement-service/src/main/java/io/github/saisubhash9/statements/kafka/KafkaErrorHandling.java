package io.github.saisubhash9.statements.kafka;

import io.github.saisubhash9.statements.event.InvalidEventException;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Two kinds of failure, handled differently (DESIGN.md section 6).
 *
 * <ul>
 * <li><b>Permanent</b> (a malformed or invalid event, a constraint violation): retrying cannot help.
 * The record goes to the dead-letter topic, and its offset is committed only after Kafka confirms
 * that send. A non-empty DLT counts as drift until someone repairs and replays it.</li>
 * <li><b>Everything else</b> (database down, lock timeout, a crash hook): retried forever with
 * backoff. The offset does not move, so lag grows and alerts, but nothing is skipped. Sending a
 * valid event to the DLT because the database blinked would silently lose it.</li>
 * </ul>
 *
 * Spring Boot wires this bean into the auto-configured listener container.
 */
@Configuration(proxyBeanMethods = false)
class KafkaErrorHandling {

	@Bean
	NewTopic deadLetterTopic(@Value("${statements.topic}") String topic,
			@Value("${statements.dlt-replicas:1}") short replicas) {
		return TopicBuilder.name(topic + ".DLT").partitions(1).replicas(replicas).build();
	}

	@Bean
	DefaultErrorHandler errorHandler(KafkaTemplate<?, ?> template, MeterRegistry metrics) {
		// Partition -1: let the producer choose, so the DLT needs no particular partition count.
		var deadLetter = new DeadLetterPublishingRecoverer(template,
				(record, error) -> new TopicPartition(record.topic() + ".DLT", -1));

		// 100 ms, doubling, capped at 5 s, with no limit on attempts or elapsed time.
		ExponentialBackOff backOff = new ExponentialBackOff(100, 2.0);
		backOff.setMaxInterval(5_000);

		DefaultErrorHandler handler = new DefaultErrorHandler((record, error) -> {
			deadLetter.accept(record, error);
			metrics.counter("statements.dlt").increment();
		}, backOff);
		handler.addNotRetryableExceptions(InvalidEventException.class, DataIntegrityViolationException.class);
		handler.setRetryListeners((record, error, attempt) -> metrics
			.counter("statements.delivery.failures", "error", rootCause(error).getClass().getSimpleName())
			.increment());
		return handler;
	}

	private static Throwable rootCause(Throwable error) {
		Throwable root = error;
		while (root.getCause() != null) {
			root = root.getCause();
		}
		return root;
	}
}
