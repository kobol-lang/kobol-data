package org.kobol_lang.messaging.kafka;

import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessagePublisher;
import org.kobol_lang.messaging.MessagingException;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Idempotent Kafka publisher with {@code acks=all}.
 *
 * <p>A publish returns only after the broker confirmed the record or the
 * configured delivery timeout expired. When a transactional id is configured,
 * {@link #publishAll(List)} writes the whole batch in one transaction; a failure
 * aborts the transaction and no record becomes visible to {@code read_committed}
 * consumers.
 */
public final class KafkaPublisher implements MessagePublisher, AutoCloseable {
    private final KafkaPublisherSettings settings;
    private final Producer<byte[], byte[]> producer;
    private final Object lock = new Object();

    private boolean closed;
    private boolean transactionsInitialized;

    public KafkaPublisher(KafkaPublisherSettings settings) {
        this(settings, create(settings));
    }

    KafkaPublisher(KafkaPublisherSettings settings, Producer<byte[], byte[]> producer) {
        this.settings = Objects.requireNonNull(settings, "Kafka publisher settings are required");
        this.producer = Objects.requireNonNull(producer, "Kafka producer is required");
    }

    @Override
    public void publish(MessageEnvelope message) {
        Objects.requireNonNull(message, "Message is required");
        synchronized (lock) {
            ensureOpen();
            ProducerRecord<byte[], byte[]> record = KafkaHeaders.toRecord(
                settings.getTopic().getName(),
                message,
                0
            );
            if (settings.getTransactionalId() == null) {
                sendAndWait(record);
                return;
            }
            ensureTransactions();
            try {
                producer.beginTransaction();
                sendAndWait(record);
                producer.commitTransaction();
            } catch (RuntimeException failure) {
                abortQuietly();
                throw failure instanceof MessagingException
                    ? failure
                    : KafkaErrors.publish(failure);
            }
        }
    }

    /**
     * Publishes a batch. Without a transactional id the records are sent one by
     * one with individual confirms. With a transactional id the batch commits
     * atomically.
     */
    public void publishAll(List<MessageEnvelope> messages) {
        Objects.requireNonNull(messages, "Messages are required");
        if (messages.isEmpty()) {
            return;
        }
        synchronized (lock) {
            ensureOpen();
            if (settings.getTransactionalId() == null) {
                for (MessageEnvelope message : messages) {
                    Objects.requireNonNull(message, "Message is required");
                    sendAndWait(KafkaHeaders.toRecord(settings.getTopic().getName(), message, 0));
                }
                return;
            }
            ensureTransactions();
            try {
                producer.beginTransaction();
                for (MessageEnvelope message : messages) {
                    Objects.requireNonNull(message, "Message is required");
                    sendAndWait(KafkaHeaders.toRecord(settings.getTopic().getName(), message, 0));
                }
                producer.commitTransaction();
            } catch (RuntimeException failure) {
                abortQuietly();
                throw failure instanceof MessagingException
                    ? failure
                    : KafkaErrors.publish(failure);
            }
        }
    }

    public boolean isClosed() {
        synchronized (lock) {
            return closed;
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
                producer.close(settings.getCloseTimeout());
            } catch (RuntimeException ignored) {
                // Close is best effort; the producer is already unusable.
            }
        }
    }

    private void sendAndWait(ProducerRecord<byte[], byte[]> record) {
        try {
            Future<RecordMetadata> future = producer.send(record);
            future.get(settings.getDeliveryTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw KafkaErrors.publish(interrupted);
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            throw KafkaErrors.publish(cause == null ? failure : cause);
        } catch (java.util.concurrent.TimeoutException timeout) {
            throw KafkaErrors.publish(timeout);
        } catch (RuntimeException failure) {
            throw KafkaErrors.publish(failure);
        }
    }

    private void ensureTransactions() {
        if (transactionsInitialized) {
            return;
        }
        try {
            producer.initTransactions();
            transactionsInitialized = true;
        } catch (RuntimeException failure) {
            throw KafkaErrors.configuration("Kafka transaction initialization failed", failure);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw KafkaErrors.closed("publish");
        }
    }

    private void abortQuietly() {
        try {
            producer.abortTransaction();
        } catch (RuntimeException ignored) {
            // The original failure is the useful diagnostic.
        }
    }

    private static Producer<byte[], byte[]> create(KafkaPublisherSettings settings) {
        Objects.requireNonNull(settings, "Kafka publisher settings are required");
        try {
            return new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(
                settings.toProducerProperties()
            );
        } catch (RuntimeException failure) {
            throw KafkaErrors.configuration("Kafka producer creation failed", failure);
        }
    }
}
