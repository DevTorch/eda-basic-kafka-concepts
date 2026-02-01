package com.example.edabasic.consumer;

import com.example.edabasic.domain.SimpleEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Demonstration consumer with MANUAL acknowledgment.
 *
 * <p>For learning purposes, this consumer can inject random failures to demonstrate:
 * <ul>
 *   <li>retries via {@code DefaultErrorHandler}</li>
 *   <li>dead-letter publishing to DLT via {@code DeadLetterPublishingRecoverer}</li>
 * </ul>
 */
@Component
public class SimpleEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(SimpleEventConsumer.class);

    private final boolean injectRandomFailures;
    private final double failureProbability;

    public SimpleEventConsumer(
            @Value("${app.processing.inject-random-failures:true}") boolean injectRandomFailures,
            @Value("${app.processing.failure-probability:0.02}") double failureProbability
    ) {
        this.injectRandomFailures = injectRandomFailures;
        this.failureProbability = failureProbability;
    }

    @KafkaListener(topics = "${app.kafka.topic}", containerFactory = "kafkaListenerContainerFactory")
    public void onMessage(ConsumerRecord<String, SimpleEvent> record, Acknowledgment ack) {
        SimpleEvent event = record.value();

        log.info("CONSUMED topic={} partition={} offset={} key={} publishedAt={} randomValue={}",
                record.topic(), record.partition(), record.offset(), record.key(),
                event.publishedAt(), event.randomValue());

        // Inject random failure for checking retries and DLT
        if (injectRandomFailures && ThreadLocalRandom.current().nextDouble() < failureProbability) {
            throw new RuntimeException("Injected demo failure (for retries/DLT)");
        }

        ack.acknowledge();
    }
}
