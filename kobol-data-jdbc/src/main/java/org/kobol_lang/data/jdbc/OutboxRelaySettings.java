package org.kobol_lang.data.jdbc;

import java.time.Duration;
import java.util.Objects;

/** Configuration for the JDBC outbox relay loop. */
public final class OutboxRelaySettings {
    private final int batchSize;
    private final Duration leaseDuration;
    private final Duration heartbeatInterval;
    private final Duration pollInterval;
    private final Duration shutdownTimeout;

    private OutboxRelaySettings(Builder builder) {
        if (builder.batchSize < 1) {
            throw new IllegalArgumentException("Batch size must be at least 1");
        }
        this.batchSize = builder.batchSize;
        this.leaseDuration = requirePositive(builder.leaseDuration, "Lease duration");
        this.heartbeatInterval = requirePositive(builder.heartbeatInterval, "Heartbeat interval");
        this.pollInterval = requirePositive(builder.pollInterval, "Poll interval");
        this.shutdownTimeout = requirePositive(builder.shutdownTimeout, "Shutdown timeout");
        if (heartbeatInterval.compareTo(leaseDuration) >= 0) {
            throw new IllegalArgumentException("Heartbeat interval must be shorter than the lease duration");
        }
    }

    public static OutboxRelaySettings defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public int getBatchSize() {
        return batchSize;
    }

    public Duration getLeaseDuration() {
        return leaseDuration;
    }

    public Duration getHeartbeatInterval() {
        return heartbeatInterval;
    }

    public Duration getPollInterval() {
        return pollInterval;
    }

    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name + " is required");
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    /** Fluent builder for {@link OutboxRelaySettings}. */
    public static final class Builder {
        private int batchSize = 32;
        private Duration leaseDuration = Duration.ofSeconds(30L);
        private Duration heartbeatInterval = Duration.ofSeconds(10L);
        private Duration pollInterval = Duration.ofSeconds(1L);
        private Duration shutdownTimeout = Duration.ofSeconds(5L);

        private Builder() {
        }

        public Builder batchSize(int value) {
            this.batchSize = value;
            return this;
        }

        public Builder leaseDuration(Duration value) {
            this.leaseDuration = value;
            return this;
        }

        public Builder heartbeatInterval(Duration value) {
            this.heartbeatInterval = value;
            return this;
        }

        public Builder pollInterval(Duration value) {
            this.pollInterval = value;
            return this;
        }

        public Builder shutdownTimeout(Duration value) {
            this.shutdownTimeout = value;
            return this;
        }

        public OutboxRelaySettings build() {
            return new OutboxRelaySettings(this);
        }
    }
}
