package com.example.edabasic.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Strongly-typed application properties.
 */
@ConfigurationProperties(prefix = "app.kafka")
public record AppKafkaProperties(
        String topic,
        String dltSuffix,
        String consumerGroupId
) {
    /**
     * Dead-letter topic name derived from main topic + suffix.
     */
    public String dltTopic() {
        return topic + dltSuffix;
    }
}
