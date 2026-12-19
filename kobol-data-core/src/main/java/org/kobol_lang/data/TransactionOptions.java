package org.kobol_lang.data;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable options for one explicit transaction.
 *
 * <p>The default timeout is 30 seconds so a forgotten transaction cannot hold a
 * connection forever. A read-only transaction rejects writes at the adapter.
 */
public final class TransactionOptions {
    private static final String DEFAULT_NAME = "kobol-transaction";
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private final String name;
    private final boolean readOnly;
    private final IsolationLevel isolation;
    private final Duration timeout;

    private TransactionOptions(Builder builder) {
        this.name = Contracts.text(builder.name, "Transaction name");
        this.readOnly = builder.readOnly;
        this.isolation = Objects.requireNonNull(builder.isolation, "Isolation level is required");
        this.timeout = Objects.requireNonNull(builder.timeout, "Timeout is required");
        if (this.timeout.isNegative()) {
            throw new IllegalArgumentException("Timeout must not be negative");
        }
    }

    /** Default read-write transaction with the datasource isolation and a 30 second timeout. */
    public static TransactionOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getName() {
        return name;
    }

    public boolean isReadOnly() {
        return readOnly;
    }

    public IsolationLevel getIsolation() {
        return isolation;
    }

    /** Maximum time the transaction may run. {@link Duration#ZERO} disables the limit. */
    public Duration getTimeout() {
        return timeout;
    }

    public Builder toBuilder() {
        return builder()
            .name(name)
            .readOnly(readOnly)
            .isolation(isolation)
            .timeout(timeout);
    }

    /** Fluent builder for {@link TransactionOptions}. */
    public static final class Builder {
        private String name = DEFAULT_NAME;
        private boolean readOnly;
        private IsolationLevel isolation = IsolationLevel.DEFAULT;
        private Duration timeout = DEFAULT_TIMEOUT;

        private Builder() {
        }

        public Builder name(String value) {
            this.name = Contracts.text(value, "Transaction name");
            return this;
        }

        public Builder readOnly(boolean value) {
            this.readOnly = value;
            return this;
        }

        public Builder isolation(IsolationLevel value) {
            this.isolation = Objects.requireNonNull(value, "Isolation level is required");
            return this;
        }

        public Builder timeout(Duration value) {
            this.timeout = Objects.requireNonNull(value, "Timeout is required");
            if (value.isNegative()) {
                throw new IllegalArgumentException("Timeout must not be negative");
            }
            return this;
        }

        public TransactionOptions build() {
            return new TransactionOptions(this);
        }
    }
}
