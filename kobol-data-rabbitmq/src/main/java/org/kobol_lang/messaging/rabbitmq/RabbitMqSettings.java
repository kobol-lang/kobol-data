package org.kobol_lang.messaging.rabbitmq;

import java.time.Duration;
import java.util.Objects;

/** Complete RabbitMQ adapter settings. */
public final class RabbitMqSettings {
    private static final int DEFAULT_PREFETCH = 50;
    private static final int DEFAULT_CONCURRENCY = 4;
    private static final Duration DEFAULT_CONFIRM_TIMEOUT = Duration.ofSeconds(10L);
    private static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(30L);

    private final RabbitMqConnectionSettings connection;
    private final RabbitMqTopology topology;
    private final int prefetch;
    private final int concurrency;
    private final Duration confirmTimeout;
    private final Duration shutdownTimeout;

    private RabbitMqSettings(Builder builder) {
        this.connection = Objects.requireNonNull(builder.connection, "Connection settings are required");
        this.topology = Objects.requireNonNull(builder.topology, "Topology is required");
        this.prefetch = positive(builder.prefetch, "Prefetch");
        this.concurrency = positive(builder.concurrency, "Concurrency");
        this.confirmTimeout = positive(builder.confirmTimeout, "Confirm timeout");
        this.shutdownTimeout = positive(builder.shutdownTimeout, "Shutdown timeout");
    }

    public static Builder builder(RabbitMqConnectionSettings connection, RabbitMqTopology topology) {
        return new Builder(connection, topology);
    }

    public static RabbitMqSettings defaults(RabbitMqTopology topology) {
        return builder(RabbitMqConnectionSettings.builder().build(), topology).build();
    }

    public RabbitMqConnectionSettings getConnection() {
        return connection;
    }

    public RabbitMqTopology getTopology() {
        return topology;
    }

    public int getPrefetch() {
        return prefetch;
    }

    public int getConcurrency() {
        return concurrency;
    }

    public Duration getConfirmTimeout() {
        return confirmTimeout;
    }

    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    private static int positive(int value, String name) {
        if (value < 1) {
            throw new IllegalArgumentException(name + " must be at least 1");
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

    /** Fluent builder for {@link RabbitMqSettings}. */
    public static final class Builder {
        private final RabbitMqConnectionSettings connection;
        private final RabbitMqTopology topology;
        private int prefetch = DEFAULT_PREFETCH;
        private int concurrency = DEFAULT_CONCURRENCY;
        private Duration confirmTimeout = DEFAULT_CONFIRM_TIMEOUT;
        private Duration shutdownTimeout = DEFAULT_SHUTDOWN_TIMEOUT;

        private Builder(RabbitMqConnectionSettings connection, RabbitMqTopology topology) {
            this.connection = connection;
            this.topology = topology;
        }

        public Builder prefetch(int value) {
            this.prefetch = value;
            return this;
        }

        public Builder concurrency(int value) {
            this.concurrency = value;
            return this;
        }

        public Builder confirmTimeout(Duration value) {
            this.confirmTimeout = value;
            return this;
        }

        public Builder shutdownTimeout(Duration value) {
            this.shutdownTimeout = value;
            return this;
        }

        public RabbitMqSettings build() {
            return new RabbitMqSettings(this);
        }
    }
}
