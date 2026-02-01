package com.example.edabasic.api;

import com.example.edabasic.service.PublishService;
import com.example.edabasic.service.PublishService.PublishStats;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

/**
 * REST API to manage publishing demo events to Kafka.
 */
@RestController
@RequestMapping("/api/v1")
@Validated
public class PublishController {

    private final PublishService publishService;

    public PublishController(PublishService publishService) {
        this.publishService = publishService;
    }

    @Operation(summary = "Publish N demo events to Kafka")
    @PostMapping("/publish")
    public PublishStats publish(
            @RequestParam
            @Min(1) @Max(100_000)
            @Schema(description = "How many events to publish", example = "1000")
            int count
    ) {
        return publishService.publishBatch(count);
    }
}
