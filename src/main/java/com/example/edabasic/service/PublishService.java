package com.example.edabasic.service;

import com.example.edabasic.config.AppKafkaProperties;
import com.example.edabasic.domain.SimpleEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Produces demo events to Kafka and logs per-send details plus aggregated statistics.
 */
@Service
public class PublishService {

    private static final Logger log = LoggerFactory.getLogger(PublishService.class);

    private final KafkaTemplate<String, SimpleEvent> kafkaTemplate;
    private final AppKafkaProperties props;
    private final EventFactory eventFactory;

    public PublishService(KafkaTemplate<String, SimpleEvent> kafkaTemplate,
                          AppKafkaProperties props,
                          EventFactory eventFactory) {
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
        this.eventFactory = eventFactory;
    }

    /**
     * Sends {@code count} events to Kafka topic.
     *
     * @return aggregated statistics of the sending batch.
     */
    public PublishStats publishBatch(int count) {
        if (count <= 0) {
            return PublishStats.empty(props.topic());
        }

        Instant start = Instant.now();
        AtomicInteger seq = new AtomicInteger(0);

        List<CompletableFuture<SendResult<String, SimpleEvent>>> futures = new ArrayList<>(count);

        for (int i = 0; i < count; i++) {
            int idx = seq.incrementAndGet();
            String key = randomKey();
            SimpleEvent event = eventFactory.newEvent();

            CompletableFuture<SendResult<String, SimpleEvent>> f = kafkaTemplate
                    .send(props.topic(), key, event)
                    .whenComplete((res, ex) -> {
                        if (ex != null) {
                            log.error("SENT-FAIL #{}/{} topic={} key={} err={}",
                                    idx, count, props.topic(), key, ex.toString());
                            return;
                        }
                        RecordMetadata m = Objects.requireNonNull(res).getRecordMetadata();
                        log.info("SENT-OK #{}/{} topic={} partition={} offset={} key={} publishedAt={}",
                                idx, count, m.topic(), m.partition(), m.offset(), key, event.publishedAt());
                    });

            futures.add(f);
        }

        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();

        Map<Integer, Long> byPartition = new TreeMap<>();
        long ok = 0;
        long failed = 0;

        for (CompletableFuture<SendResult<String, SimpleEvent>> f : futures) {
            try {
                SendResult<String, SimpleEvent> r = f.join();
                ok++;
                int p = r.getRecordMetadata().partition();
                byPartition.put(p, byPartition.getOrDefault(p, 0L) + 1L);
            } catch (Exception e) {
                failed++;
            }
        }

        Duration took = Duration.between(start, Instant.now());

        PublishStats stats = new PublishStats(props.topic(), count, ok, failed, took, byPartition);

        log.info("BATCH-STATS topic={} requested={} ok={} failed={} tookMs={} partitions={}",
                stats.topic(), stats.requested(), stats.ok(), stats.failed(),
                stats.took().toMillis(), stats.byPartition());

        return stats;
    }

    private String randomKey() {
        // Keys may repeat => will influence partition distribution for same key.
        int k = ThreadLocalRandom.current().nextInt(0, 50);
        return "key-" + k;
    }

    /**
     * Aggregated statistics for a publish batch.
     */
    public record PublishStats(
            String topic,
            int requested,
            long ok,
            long failed,
            Duration took,
            Map<Integer, Long> byPartition
    ) {
        public static PublishStats empty(String topic) {
            return new PublishStats(topic, 0, 0, 0, Duration.ZERO, Map.of());
        }
    }
}
