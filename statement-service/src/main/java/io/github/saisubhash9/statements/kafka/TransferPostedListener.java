package io.github.saisubhash9.statements.kafka;

import io.github.saisubhash9.statements.event.EventParser;
import io.github.saisubhash9.statements.projection.StatementProjector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * One record at a time, per partition. With ack-mode=record the container commits this record's
 * offset only after this method returns, which is after the projector's DB commit. Any exception
 * goes to the error handler in KafkaErrorHandling.
 */
@Component
class TransferPostedListener {

	static final String LISTENER_ID = "transfer-posted";

	private final EventParser parser;
	private final StatementProjector projector;

	TransferPostedListener(EventParser parser, StatementProjector projector) {
		this.parser = parser;
		this.projector = projector;
	}

	@KafkaListener(id = LISTENER_ID, idIsGroup = false, topics = "${statements.topic}")
	void onTransferPosted(ConsumerRecord<String, String> record) {
		projector.apply(parser.parse(record.value()));
	}
}
