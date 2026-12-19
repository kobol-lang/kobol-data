package org.kobol_lang.data.jdbc;

import java.time.Duration;
import java.util.Objects;

/** Configuration for the JDBC outbox store. */
public final class OutboxStoreSettings {
    public static final String DEFAULT_TABLE = "kobol_outbox";

    private final String tableName;
    private final int maxAttempts;
    private final Duration retryDelay;
    private final Duration maxRetryDelay;

    private OutboxStoreSettings(Builder builder) {
        this.tableName = SqlIdentifier.require(builder.tableName, "Outbox table");
        if (builder.maxAttempts < 1) {
            throw new IllegalArgumentException("Max attempts must be at least 1");
        }
        this.maxAttempts = builder.maxAttempts;
        this.retryDelay = requirePositive(builder.retryDelay, "Retry delay");
        this.maxRetryDelay = requirePositive(builder.maxRetryDelay, "Maximum retry delay");
        if (maxRetryDelay.compareTo(retryDelay) < 0) {
            throw new IllegalArgumentException("Maximum retry delay must not be shorter than the retry delay");
        }
    }

    public static OutboxStoreSettings defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getTableName() {
        return tableName;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public Duration getRetryDelay() {
        return retryDelay;
    }

    public Duration getMaxRetryDelay() {
        return maxRetryDelay;
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name + " is required");
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    /** Fluent builder for {@link OutboxStoreSettings}. */
    public static final class Builder {
        private String tableName = DEFAULT_TABLE;
        private int maxAttempts = 5;
        private Duration retryDelay = Duration.ofSeconds(1L);
        private Duration maxRetryDelay = Duration.ofMinutes(1L);

        private Builder() {
        }

        public Builder tableName(String value) {
            this.tableName = value;
            return this;
        }

        public Builder maxAttempts(int value) {
            this.maxAttempts = value;
            return this;
        }

        public Builder retryDelay(Duration value) {
            this.retryDelay = value;
            return this;
        }

        public Builder maxRetryDelay(Duration value) {
            this.maxRetryDelay = value;
            return this;
        }

        public OutboxStoreSettings build() {
            return new OutboxStoreSettings(this);
        }
    }
}
