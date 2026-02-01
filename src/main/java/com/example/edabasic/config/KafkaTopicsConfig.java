package com.example.edabasic.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.HashMap;
import java.util.Map;

/**
 * Creates Kafka topics at application startup via {@link KafkaAdmin}.
 *
 * <p>This replaces external init containers and keeps the demo self-contained.
 * In production, topics are often managed via IaC / GitOps / platform tooling.</p>
 */
@Configuration
public class KafkaTopicsConfig {

    /**
     * Admin client used by Spring to create/inspect topics on startup.
     */
    @Bean
    public KafkaAdmin kafkaAdmin(KafkaProperties props) {
        Map<String, Object> cfg = new HashMap<>(props.buildAdminProperties(null));
        cfg.putIfAbsent(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        cfg.putIfAbsent(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 60_000);
        return new KafkaAdmin(cfg);
    }

    /**
     * Main topic for demo events.
     */
    @Bean
    public NewTopic simpleEventsTopic(AppKafkaProperties appProps) {
        return new NewTopic(appProps.topic(), 5, (short) 3);
    }

    /**
     * Dead-letter topic for poison messages.
     */
    @Bean
    public NewTopic simpleEventsDltTopic(AppKafkaProperties appProps) {
        return new NewTopic(appProps.dltTopic(), 5, (short) 3);
    }
}
