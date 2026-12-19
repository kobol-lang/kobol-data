package org.kobol_lang.messaging.rabbitmq;

import java.time.Duration;
import java.util.Objects;

/**
 * Queue and exchange names for one RabbitMQ destination.
 *
 * <p>The main queue dead-letters rejected messages to {@code deadLetterExchange}
 * with {@code deadLetterRoutingKey}. Retryable messages go to a TTL retry queue
 * that dead-letters back to the main exchange after the configured delay.
 */
public final class RabbitMqTopology {
    private static final Duration DEFAULT_RETRY_DELAY = Duration.ofSeconds(30L);
    private static final int DEFAULT_MAX_ATTEMPTS = 5;

    private final String exchange;
    private final String routingKey;
    private final String queue;
    private final String deadLetterExchange;
    private final String deadLetterQueue;
    private final String deadLetterRoutingKey;
    private final String retryQueue;
    private final Duration retryDelay;
    private final int maxAttempts;

    private RabbitMqTopology(Builder builder) {
        this.exchange = text(builder.exchange, "Exchange");
        this.routingKey = text(builder.routingKey, "Routing key");
        this.queue = text(builder.queue, "Queue");
        this.deadLetterExchange = text(builder.deadLetterExchange, "Dead-letter exchange");
        this.deadLetterQueue = text(builder.deadLetterQueue, "Dead-letter queue");
        this.deadLetterRoutingKey = text(builder.deadLetterRoutingKey, "Dead-letter routing key");
        this.retryQueue = text(builder.retryQueue, "Retry queue");
        this.retryDelay = positive(builder.retryDelay, "Retry delay");
        this.maxAttempts = nonNegative(builder.maxAttempts);
    }

    public static Builder builder(String queue, String exchange, String routingKey) {
        return new Builder(queue, exchange, routingKey);
    }

    public String getExchange() {
        return exchange;
    }

    public String getRoutingKey() {
        return routingKey;
    }

    public String getQueue() {
        return queue;
    }

    public String getDeadLetterExchange() {
        return deadLetterExchange;
    }

    public String getDeadLetterQueue() {
        return deadLetterQueue;
    }

    public String getDeadLetterRoutingKey() {
        return deadLetterRoutingKey;
    }

    public String getRetryQueue() {
        return retryQueue;
    }

    public Duration getRetryDelay() {
        return retryDelay;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    private static String text(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " is required");
        }
        if (value.length() > 255) {
            throw new IllegalArgumentException(name + " must be at most 255 characters");
        }
        return value;
    }

    private static Duration positive(Duration value, String name) {
        Objects.requireNonNull(value, name + " is required");
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private static int nonNegative(int value) {
        if (value < 0) {
            throw new IllegalArgumentException("Max attempts must not be negative");
        }
        return value;
    }

    /** Fluent builder for {@link RabbitMqTopology}. */
    public static final class Builder {
        private final String queue;
        private final String exchange;
        private final String routingKey;
        private String deadLetterExchange;
        private String deadLetterQueue;
        private String deadLetterRoutingKey;
        private String retryQueue;
        private Duration retryDelay = DEFAULT_RETRY_DELAY;
        private int maxAttempts = DEFAULT_MAX_ATTEMPTS;

        private Builder(String queue, String exchange, String routingKey) {
            this.queue = queue;
            this.exchange = exchange;
            this.routingKey = routingKey;
            this.deadLetterExchange = exchange + ".dlx";
            this.deadLetterQueue = queue + ".dlq";
            this.deadLetterRoutingKey = queue + ".dead";
            this.retryQueue = queue + ".retry";
        }

        public Builder deadLetterExchange(String value) {
            this.deadLetterExchange = value;
            return this;
        }

        public Builder deadLetterQueue(String value) {
            this.deadLetterQueue = value;
            return this;
        }

        public Builder deadLetterRoutingKey(String value) {
            this.deadLetterRoutingKey = value;
            return this;
        }

        public Builder retryQueue(String value) {
            this.retryQueue = value;
            return this;
        }

        public Builder retryDelay(Duration value) {
            this.retryDelay = value;
            return this;
        }

        public Builder maxAttempts(int value) {
            this.maxAttempts = value;
            return this;
        }

        public RabbitMqTopology build() {
            return new RabbitMqTopology(this);
        }
    }
}
