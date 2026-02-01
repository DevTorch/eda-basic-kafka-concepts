package com.example.edabasic;

import com.example.edabasic.config.AppKafkaProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

import java.time.Clock;

/**
 * Application entry point for EDA Kafka basics demo.
 */
@SpringBootApplication
@EnableConfigurationProperties(AppKafkaProperties.class)
public class EdaBasicKafkaConceptsApplication {

    public static void main(String[] args) {
        SpringApplication.run(EdaBasicKafkaConceptsApplication.class, args);
    }

    /**
     * Clock bean to make time deterministic in tests and explicit in code.
     */
    @org.springframework.context.annotation.Bean
    public Clock clock() {
        return Clock.systemUTC();
    }
}
