package org.kobol_lang.messaging.kafka;

import org.kobol_lang.messaging.MessageEnvelope;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.fail;

/** Shared fixtures for Kafka adapter semantics tests. */
final class KafkaTestSupport {
    static final String TOPIC = "orders.created";
    static final String GROUP = "orders-service";
    static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private KafkaTestSupport() {
    }

    static KafkaConnectionSettings connection() {
        return KafkaConnectionSettings.builder("localhost:9092")
            .clientId("kobol-test")
            .build();
    }

    static KafkaTopic topic() {
        return KafkaTopic.builder(TOPIC).build();
    }

    static KafkaPublisherSettings publisherSettings() {
        return KafkaPublisherSettings.builder(connection(), topic())
            .deliveryTimeout(Duration.ofSeconds(2L))
            .closeTimeout(Duration.ofSeconds(2L))
            .build();
    }

    static KafkaPublisherSettings transactionalPublisherSettings(String transactionalId) {
        return KafkaPublisherSettings.builder(connection(), topic())
            .transactionalId(transactionalId)
            .deliveryTimeout(Duration.ofSeconds(2L))
            .closeTimeout(Duration.ofSeconds(2L))
            .build();
    }

    static KafkaConsumerSettings consumerSettings() {
        return KafkaConsumerSettings.builder(connection(), topic(), GROUP)
            .pollTimeout(Duration.ofMillis(50L))
            .retryBackoff(Duration.ofMillis(25L))
            .commitTimeout(Duration.ofSeconds(2L))
            .shutdownTimeout(Duration.ofSeconds(2L))
            .maxAttempts(5)
            .maxConsecutiveFailures(3)
            .maxPollRecords(10)
            .build();
    }

    static MessageEnvelope envelope(String id) {
        return MessageEnvelope.builder(
                id,
                TOPIC,
                ("payload-" + id).getBytes(StandardCharsets.UTF_8),
                Instant.parse("2026-12-08T09:30:00Z")
            )
            .routingKey("order-" + id)
            .contentType("application/json")
            .headers(Collections.singletonMap("tenant", "acme"))
            .correlationId("corr-" + id)
            .causationId("cause-" + id)
            .build();
    }

    static ConsumerRecord<byte[], byte[]> record(String id, long offset) {
        ProducerRecord<byte[], byte[]> record = KafkaHeaders.toRecord(TOPIC, envelope(id), 0);
        return new ConsumerRecord<byte[], byte[]>(
            record.topic(),
            0,
            offset,
            0L,
            TimestampType.CREATE_TIME,
            -1,
            -1,
            record.key(),
            record.value(),
            record.headers(),
            Optional.empty()
        );
    }

    static ConsumerRecord<byte[], byte[]> recordWithoutId(long offset) {
        ProducerRecord<byte[], byte[]> record = KafkaHeaders.toRecord(TOPIC, envelope("x"), 0);
        record.headers().remove(org.kobol_lang.messaging.MessageHeaders.MESSAGE_ID);
        return new ConsumerRecord<byte[], byte[]>(
            record.topic(),
            0,
            offset,
            0L,
            TimestampType.CREATE_TIME,
            -1,
            -1,
            record.key(),
            record.value(),
            record.headers(),
            Optional.empty()
        );
    }

    static void await(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (!condition.getAsBoolean()) {
            fail(description);
        }
    }

    /** In-memory dead-letter sink that records the original metadata. */
    static final class RecordingDeadLetter implements KafkaDeadLetter {
        private final List<DeadLetter> records = Collections.synchronizedList(new ArrayList<DeadLetter>());

        @Override
        public void deadLetter(
            ConsumerRecord<byte[], byte[]> record,
            int attempts,
            String reason,
            Throwable failure
        ) {
            records.add(new DeadLetter(record, attempts, reason, failure));
        }

        @Override
        public void close() {
            // Nothing to close.
        }

        List<DeadLetter> records() {
            synchronized (records) {
                return new ArrayList<DeadLetter>(records);
            }
        }

        int count() {
            return records.size();
        }
    }

    static final class DeadLetter {
        private final ConsumerRecord<byte[], byte[]> record;
        private final int attempts;
        private final String reason;
        private final Throwable failure;

        private DeadLetter(
            ConsumerRecord<byte[], byte[]> record,
            int attempts,
            String reason,
            Throwable failure
        ) {
            this.record = record;
            this.attempts = attempts;
            this.reason = reason;
            this.failure = failure;
        }

        ConsumerRecord<byte[], byte[]> record() {
            return record;
        }

        int attempts() {
            return attempts;
        }

        String reason() {
            return reason;
        }

        Throwable failure() {
            return failure;
        }
    }
}
