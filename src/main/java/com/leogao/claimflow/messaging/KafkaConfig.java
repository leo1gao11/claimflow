package com.leogao.claimflow.messaging;

import com.leogao.claimflow.config.ClaimFlowProperties;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration(proxyBeanMethods = false)
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    NewTopic claimsTopic(ClaimFlowProperties props) {
        // replicas(1) suits the single-broker dev setup; use 3 (and min.insync.replicas=2) in production.
        return TopicBuilder.name(props.kafka().topic()).partitions(props.kafka().partitions()).replicas(1).build();
    }

    @Bean
    NewTopic claimsDeadLetterTopic(ClaimFlowProperties props) {
        // Same partition count as the source topic: failed records keep their partition number.
        return TopicBuilder.name(props.kafka().dltTopic()).partitions(props.kafka().partitions()).replicas(1).build();
    }

    /**
     * Error handling for every listener:
     * <ol>
     *   <li>transient failures (DB timeout, optimistic lock...) are retried in place with
     *       exponential back-off — the partition pauses, so ordering per member is kept;</li>
     *   <li>after the last retry, or immediately for poison messages, the record is copied to the
     *       dead-letter topic with the exception in its headers, and the offset is committed.</li>
     * </ol>
     * Spring Boot wires this bean into the default listener container factory.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, ClaimFlowProperties props) {
        String dlt = props.kafka().dltTopic();
        var recoverer = new DeadLetterPublishingRecoverer(template, (record, ex) -> {
            if (dlt.equals(record.topic())) {
                // Never loop a dead letter back onto its own topic.
                log.error("Dropping record from {} after repeated failures: {}", dlt, ex.toString());
                return null;
            }
            return new TopicPartition(dlt, record.partition());
        });

        ClaimFlowProperties.Retry retry = props.kafka().retry();
        ExponentialBackOff backOff = new ExponentialBackOffWithMaxRetries(retry.maxRetries());
        backOff.setInitialInterval(retry.initialInterval().toMillis());
        backOff.setMultiplier(retry.multiplier());
        backOff.setMaxInterval(retry.maxInterval().toMillis());

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(InvalidClaimEventException.class, DeserializationException.class);
        return handler;
    }
}
