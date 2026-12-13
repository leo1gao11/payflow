package com.leogao.payflow.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Polls the outbox table and publishes events to Kafka.
 *
 * <p>Delivery is at-least-once: if the app crashes after Kafka acks but before the
 * DB commit, the event is sent again on the next poll. Consumers de-duplicate on the
 * {@code eventId} header. Events for the same transfer share a partition key, so
 * per-aggregate ordering is preserved.
 */
@Component
@ConditionalOnProperty(prefix = "payflow.outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outbox;
    private final KafkaTemplate<String, String> kafka;
    private final String topic;
    private final int batchSize;

    public OutboxRelay(OutboxRepository outbox,
                       KafkaTemplate<String, String> kafka,
                       @Value("${payflow.outbox.topic}") String topic,
                       @Value("${payflow.outbox.batch-size:100}") int batchSize) {
        this.outbox = outbox;
        this.kafka = kafka;
        this.topic = topic;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${payflow.outbox.poll-interval-ms:500}")
    @Transactional
    public void relay() {
        List<OutboxEvent> batch = outbox.claimBatch(batchSize);
        for (OutboxEvent event : batch) {
            try {
                var record = new ProducerRecord<String, String>(
                        topic, event.getAggregateId().toString(), event.getPayload());
                record.headers().add("eventId", String.valueOf(event.getId()).getBytes(StandardCharsets.UTF_8));
                record.headers().add("eventType", event.getEventType().getBytes(StandardCharsets.UTF_8));
                kafka.send(record).get(10, TimeUnit.SECONDS);
                event.markPublished();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                // Stop at the first failure to keep ordering; already-sent events in
                // this batch are committed as published, the rest retry next poll.
                log.warn("Outbox relay failed at event {}: {}", event.getId(), e.getMessage());
                return;
            }
        }
        if (!batch.isEmpty()) {
            log.debug("Relayed {} outbox events", batch.size());
        }
    }
}
