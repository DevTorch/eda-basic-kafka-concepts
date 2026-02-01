package com.example.edabasic.domain;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * A simple event used for demonstrating event-driven publishing/consuming.
 *
 * <p>Payload includes:
 * <ul>
 *   <li>publishedAt: ISO-8601 timestamp</li>
 *   <li>randomValue: any random string/number (here: name + random suffix)</li>
 * </ul>
 */
@Schema(description = "Simple demo event payload")
public record SimpleEvent(
        @Schema(description = "Event publication time in ISO-8601 format", example = "2026-01-31T10:15:30.123Z")
        String publishedAt,
        @Schema(description = "Random value to make events differ", example = "Aleksei-4821")
        String randomValue
) {}
