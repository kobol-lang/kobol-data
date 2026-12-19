package org.kobol_lang.messaging.kafka;

import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Producer settings with idempotence and {@code acks=all} fixed on.
 *
 * <p>{@code deliveryTimeout} bounds one publish end to end: metadata wait,
 * retries, and broker acknowledgement. Idempotence keeps the producer sequence
 * stable across retries, so a confirmed publish is not duplicated by the client
 * itself.
 */
public final class KafkaPublisherSettings {
    private static final Duration DEFAULT_DELIVERY_TIMEOUT = Duration.ofSeconds(30L);
    private static final Duration DEFAULT_CLOSE_TIMEOUT = Duration.ofSeconds(30L);
    private static final Duration DEFAULT_LINGER = Duration.ofMillis(5L);
    private static final int DEFAULT_BATCH_SIZE = 16384;

    private final KafkaConnectionSettings connection;
    private final KafkaTopic topic;
    private final String transactionalId;
    private final Duration deliveryTimeout;
    private final Duration closeTimeout;
    private final Duration linger;
    private final int batchSize;

    private KafkaPublisherSettings(Builder builder) {
        this.connection = Objects.requireNonNull(builder.connection, "Connection settings are required");
        this.topic = Objects.requireNonNull(builder.topic, "Topic is required");
        this.transactionalId = optionalText(builder.transactionalId, "Transactional id");
        this.deliveryTimeout = positive(builder.deliveryTimeout, "Delivery timeout");
        this.closeTimeout = positive(builder.closeTimeout, "Close timeout");
        this.linger = nonNegative(builder.linger, "Linger");
        this.batchSize = nonNegative(builder.batchSize, "Batch size");
        if (linger.compareTo(deliveryTimeout) >= 0) {
            throw new IllegalArgumentException("Linger must be less than delivery timeout");
        }
    }

    public static Builder builder(KafkaConnectionSettings connection, KafkaTopic topic) {
        return new Builder(connection, topic);
    }

    public KafkaConnectionSettings getConnection() {
        return connection;
    }

    public KafkaTopic getTopic() {
        return topic;
    }

    /** Transactional id, or {@code null} when the producer writes idempotently without transactions. */
    public String getTransactionalId() {
        return transactionalId;
    }

    public Duration getDeliveryTimeout() {
        return deliveryTimeout;
    }

    public Duration getCloseTimeout() {
        return closeTimeout;
    }

    public Duration getLinger() {
        return linger;
    }

    public int getBatchSize() {
        return batchSize;
    }

    Map<String, Object> toProducerProperties() {
        Map<String, Object> properties = connection.baseProperties();
        properties.put("key.serializer", ByteArraySerializer.class.getName());
        properties.put("value.serializer", ByteArraySerializer.class.getName());
        properties.put("enable.idempotence", "true");
        properties.put("acks", "all");
        properties.put("retries", Integer.toString(Integer.MAX_VALUE));
        properties.put("max.in.flight.requests.per.connection", "5");
        properties.put("delivery.timeout.ms", Long.toString(deliveryTimeout.toMillis()));
        properties.put("linger.ms", Long.toString(linger.toMillis()));
        properties.put("batch.size", Integer.toString(batchSize));
        properties.put("max.block.ms", Long.toString(deliveryTimeout.toMillis()));
        long requestTimeout = Math.max(1L, deliveryTimeout.toMillis() - linger.toMillis() - 1L);
        properties.put("request.timeout.ms", Long.toString(requestTimeout));
        if (transactionalId != null) {
            properties.put("transactional.id", transactionalId);
        }
        return properties;
    }

    private static Duration positive(Duration value, String name) {
        Objects.requireNonNull(value, name + " is required");
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private static Duration nonNegative(Duration value, String name) {
        Objects.requireNonNull(value, name + " is required");
        if (value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return value;
    }

    private static int nonNegative(int value, String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return value;
    }

    private static String optionalText(String value, String name) {
        if (value == null) {
            return null;
        }
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    /** Fluent builder for {@link KafkaPublisherSettings}. */
    public static final class Builder {
        private final KafkaConnectionSettings connection;
        private final KafkaTopic topic;
        private String transactionalId;
        private Duration deliveryTimeout = DEFAULT_DELIVERY_TIMEOUT;
        private Duration closeTimeout = DEFAULT_CLOSE_TIMEOUT;
        private Duration linger = DEFAULT_LINGER;
        private int batchSize = DEFAULT_BATCH_SIZE;

        private Builder(KafkaConnectionSettings connection, KafkaTopic topic) {
            this.connection = connection;
            this.topic = topic;
        }

        public Builder transactionalId(String value) {
            this.transactionalId = value;
            return this;
        }

        public Builder deliveryTimeout(Duration value) {
            this.deliveryTimeout = value;
            return this;
        }

        public Builder closeTimeout(Duration value) {
            this.closeTimeout = value;
            return this;
        }

        public Builder linger(Duration value) {
            this.linger = value;
            return this;
        }

        public Builder batchSize(int value) {
            this.batchSize = value;
            return this;
        }

        public KafkaPublisherSettings build() {
            return new KafkaPublisherSettings(this);
        }
    }
}
