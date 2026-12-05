package io.github.saisubhash9.ledger.outbox;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * The relay owns the topic and creates it at startup (KafkaAdmin does this for NewTopic beans).
 * The API process skips it, so the API starts even when Kafka is down.
 *
 * <p>Compose runs one broker, so replicas=1 there. In production: replicas=3 and
 * min.insync.replicas=2, so an acked record survives losing one broker (DESIGN.md section 5).
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "ledger.kafka.create-topics", havingValue = "true")
class KafkaTopics {

	@Bean
	NewTopic transferPostedTopic(@Value("${ledger.topic}") String topic,
			@Value("${ledger.topic-partitions:3}") int partitions,
			@Value("${ledger.topic-replicas:1}") short replicas,
			@Value("${ledger.topic-min-insync-replicas:1}") int minInsyncReplicas) {
		return TopicBuilder.name(topic)
			.partitions(partitions)
			.replicas(replicas)
			.config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(minInsyncReplicas))
			.build();
	}
}
