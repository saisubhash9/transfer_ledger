package io.github.saisubhash9.statements.support;

import org.apache.kafka.clients.admin.NewTopic;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

/** In tests there is no ledger relay to create the source topic, so the tests create it. */
@TestConfiguration(proxyBeanMethods = false)
class TestTopics {

	@Bean
	NewTopic transferPostedTopic(@Value("${statements.topic}") String topic) {
		return TopicBuilder.name(topic).partitions(3).replicas(1).build();
	}
}
