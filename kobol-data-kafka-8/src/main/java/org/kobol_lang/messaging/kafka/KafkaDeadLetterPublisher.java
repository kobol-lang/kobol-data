package org.kobol_lang.messaging.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/** Sends a poison record to the dead-letter topic with its original metadata. */
final class KafkaDeadLetterPublisher implements KafkaDeadLetter {
    private final Producer<byte[], byte[]> producer;
    private final String deadLetterTopic;
    private final Duration deliveryTimeout;
    private final Duration closeTimeout;
    private final Object lock = new Object();

    private boolean closed;

    KafkaDeadLetterPublisher(
        KafkaConnectionSettings connection,
        KafkaTopic topic,
        Duration deliveryTimeout,
        Duration closeTimeout
    ) {
        this(
            create(connection, topic, deliveryTimeout, closeTimeout),
            topic.getDeadLetterName(),
            deliveryTimeout,
            closeTimeout
        );
    }

    KafkaDeadLetterPublisher(
        Producer<byte[], byte[]> producer,
        String deadLetterTopic,
        Duration deliveryTimeout
    ) {
        this(producer, deadLetterTopic, deliveryTimeout, deliveryTimeout);
    }

    KafkaDeadLetterPublisher(
        Producer<byte[], byte[]> producer,
        String deadLetterTopic,
        Duration deliveryTimeout,
        Duration closeTimeout
    ) {
        this.producer = Objects.requireNonNull(producer, "Kafka producer is required");
        this.deadLetterTopic = Objects.requireNonNull(deadLetterTopic, "Dead-letter topic is required");
        this.deliveryTimeout = Objects.requireNonNull(deliveryTimeout, "Delivery timeout is required");
        this.closeTimeout = Objects.requireNonNull(closeTimeout, "Close timeout is required");
    }

    @Override
    public void deadLetter(
        ConsumerRecord<byte[], byte[]> record,
        int attempts,
        String reason,
        Throwable failure
    ) {
        Objects.requireNonNull(record, "Record is required");
        Objects.requireNonNull(reason, "Reason is required");
        RecordHeaders headers = KafkaHeaders.deadLetterHeaders(record, attempts, reason, failure);
        ProducerRecord<byte[], byte[]> dead = new ProducerRecord<byte[], byte[]>(
            deadLetterTopic,
            null,
            record.key(),
            record.value(),
            headers
        );
        synchronized (lock) {
            if (closed) {
                throw KafkaErrors.closed("dead-letter");
            }
            try {
                Future<?> future = producer.send(dead);
                future.get(deliveryTimeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw KafkaErrors.deadLetter(interrupted);
            } catch (ExecutionException failure2) {
                Throwable cause = failure2.getCause();
                throw KafkaErrors.deadLetter(cause == null ? failure2 : cause);
            } catch (java.util.concurrent.TimeoutException timeout) {
                throw KafkaErrors.deadLetter(timeout);
            } catch (RuntimeException failure2) {
                throw KafkaErrors.deadLetter(failure2);
            }
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            try {
                producer.close(closeTimeout);
            } catch (RuntimeException ignored) {
                // Close is best effort.
            }
        }
    }

    private static Producer<byte[], byte[]> create(
        KafkaConnectionSettings connection,
        KafkaTopic topic,
        Duration deliveryTimeout,
        Duration closeTimeout
    ) {
        KafkaPublisherSettings settings = KafkaPublisherSettings.builder(connection, topic)
            .deliveryTimeout(deliveryTimeout)
            .closeTimeout(closeTimeout)
            .build();
        try {
            return new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(
                settings.toProducerProperties()
            );
        } catch (RuntimeException failure) {
            throw KafkaErrors.configuration("Kafka dead-letter producer creation failed", failure);
        }
    }
}
