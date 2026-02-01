package com.example.edabasic.config;

import com.example.edabasic.domain.SimpleEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.KafkaListenerErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;

import java.util.function.BiFunction;

/**
 * Error handling configuration:
 * <ul>
 *   <li>{@link DefaultErrorHandler} with retry (exponential backoff)</li>
 *   <li>{@link DeadLetterPublishingRecoverer} to publish to DLT after retries exhausted</li>
 *   <li>Structured logs for retry and final DLT publishing</li>
 * </ul>
 */
@Configuration
public class KafkaErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    /**
     * Dead-letter recoverer that routes all failed records to {topic + dltSuffix} keeping the same partition number.
     */
    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<String, SimpleEvent> template,
            AppKafkaProperties props
    ) {
        BiFunction<ConsumerRecord<?, ?>, Exception, org.apache.kafka.common.TopicPartition> resolver =
                (record, ex) -> new org.apache.kafka.common.TopicPartition(props.dltTopic(), record.partition());

        return new DeadLetterPublishingRecoverer(template, (record, ex) -> {
            log.error("DLT-PUBLISH topic={} partition={} offset={} key={} dltTopic={} cause={}",
                    record.topic(), record.partition(), record.offset(), record.key(),
                    props.dltTopic(), ex.toString());
            return resolver.apply(record, ex);
        });
    }

    /**
     * Default error handler:
     * - retries with exponential backoff
     * - after retries exhausted, publishes to DLT
     */
    @Bean
    public DefaultErrorHandler kafkaDefaultErrorHandler(DeadLetterPublishingRecoverer recoverer) {
        // 1s, 2s, 4s, 8s ... up to 5 retries (total attempts = 1 + retries)
        var backoff = new ExponentialBackOffWithMaxRetries(5);
        backoff.setInitialInterval(1_000L);
        backoff.setMultiplier(2.0);
        backoff.setMaxInterval(30_000L);

        var handler = new DefaultErrorHandler(recoverer, backoff);

        handler.setRetryListeners((record, ex, deliveryAttempt) -> {
            log.warn("RETRY attempt={} topic={} partition={} offset={} key={} err={}",
                    deliveryAttempt, record.topic(), record.partition(), record.offset(), record.key(), ex.toString());
        });

        return handler;
    }
}
