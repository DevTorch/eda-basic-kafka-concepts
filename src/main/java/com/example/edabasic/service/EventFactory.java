package com.example.edabasic.service;

import com.example.edabasic.domain.SimpleEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Factory that generates demo events.
 *
 * <p>Loads a list of names from CSV at startup (classpath resource) and uses it
 * to build random payloads.
 */
@Component
public class EventFactory {

    private final Clock clock;
    private final List<String> names;

    public EventFactory(
            Clock clock,
            ResourceLoader resourceLoader,
            @Value("${app.names.csv:classpath:names.csv}") String namesCsv
    ) {
        this.clock = clock;
        this.names = loadNames(resourceLoader.getResource(namesCsv));
    }

    /**
     * Creates a new {@link SimpleEvent} with ISO timestamp and random value.
     */
    public SimpleEvent newEvent() {
        String publishedAt = Instant.now(clock).toString();
        String base = names.isEmpty()
                ? "Name"
                : names.get(ThreadLocalRandom.current().nextInt(names.size()));
        int suffix = ThreadLocalRandom.current().nextInt(0, 10_000);
        return new SimpleEvent(publishedAt, base + "-" + suffix);
    }

    private List<String> loadNames(Resource resource) {
        try (BufferedReader br = new BufferedReader(
                new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8))) {
            return br.lines()
                    .map(String::trim)
                    .filter(s -> !s.isBlank())
                    .toList();
        } catch (Exception e) {
            return List.of();
        }
    }
}
