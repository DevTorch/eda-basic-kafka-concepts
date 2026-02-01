package com.example.edabasic.config;

import com.example.edabasic.domain.SimpleEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka consumer configuration with MANUAL acknowledgment and JSON deserialization.
 */
@Configuration
public class KafkaConsumerConfig {

    /**
     * ConsumerFactory configured for manual offset management.
     */
    @Bean
    public ConsumerFactory<String, SimpleEvent> consumerFactory(KafkaProperties props, AppKafkaProperties appProps) {
        Map<String, Object> config = new HashMap<>(props.buildConsumerProperties(null));

        config.putIfAbsent(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.putIfAbsent(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, appProps.consumerGroupId());

        // JsonDeserializer hardening
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.edabasic.*");
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE, SimpleEvent.class.getName());
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);

        return new DefaultKafkaConsumerFactory<>(
                config,
                new StringDeserializer(),
                new JsonDeserializer<>(SimpleEvent.class, false)
        );
    }

    /**
     * Container factory with MANUAL AckMode.
     *
     * <p>For 3 application instances, keep concurrency=1 so partitions are distributed between instances
     * rather than threads within a single instance.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, SimpleEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, SimpleEvent> cf
    ) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, SimpleEvent>();
        factory.setConsumerFactory(cf);

        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.setConcurrency(1);

        return factory;
    }
}
