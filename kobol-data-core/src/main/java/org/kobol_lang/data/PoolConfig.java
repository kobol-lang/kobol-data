package org.kobol_lang.data;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable, vendor-neutral connection pool settings.
 *
 * <p>Pool adapters translate these values. Validation here keeps every adapter
 * from accepting an ambiguous or unsafe configuration.
 */
public final class PoolConfig {
    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String driverClassName;
    private final String poolName;
    private final int maximumPoolSize;
    private final int minimumIdle;
    private final Duration connectionTimeout;
    private final Duration idleTimeout;
    private final Duration maxLifetime;
    private final boolean autoCommit;
    private final boolean readOnly;

    private PoolConfig(Builder builder) {
        this.jdbcUrl = Contracts.text(builder.jdbcUrl, "JDBC URL");
        this.username = builder.username;
        this.password = builder.password;
        this.driverClassName = builder.driverClassName;
        this.poolName = Contracts.text(builder.poolName, "Pool name");
        if (builder.maximumPoolSize < 1) {
            throw new IllegalArgumentException("Maximum pool size must be at least 1");
        }
        int idle = builder.minimumIdle == null ? builder.maximumPoolSize : builder.minimumIdle;
        if (idle < 0 || idle > builder.maximumPoolSize) {
            throw new IllegalArgumentException("Minimum idle must be between 0 and the maximum pool size");
        }
        this.maximumPoolSize = builder.maximumPoolSize;
        this.minimumIdle = idle;
        this.connectionTimeout = requireTimeout(builder.connectionTimeout, "Connection timeout");
        if (this.connectionTimeout.toMillis() < 250L) {
            throw new IllegalArgumentException("Connection timeout must be at least 250 milliseconds");
        }
        this.idleTimeout = requireDisabledOrMinimum(builder.idleTimeout, 10_000L, "Idle timeout");
        this.maxLifetime = requireDisabledOrMinimum(builder.maxLifetime, 30_000L, "Maximum lifetime");
        this.autoCommit = builder.autoCommit;
        this.readOnly = builder.readOnly;
    }

    public static Builder builder(String jdbcUrl) {
        return new Builder(jdbcUrl);
    }

    private static Duration requireTimeout(Duration value, String name) {
        Objects.requireNonNull(value, name + " is required");
        if (value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return value;
    }

    private static Duration requireDisabledOrMinimum(Duration value, long minimumMillis, String name) {
        Duration duration = requireTimeout(value, name);
        long millis = duration.toMillis();
        if (millis != 0L && millis < minimumMillis) {
            throw new IllegalArgumentException(name + " must be 0 or at least " + minimumMillis + " milliseconds");
        }
        return duration;
    }

    public String getJdbcUrl() {
        return jdbcUrl;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public String getDriverClassName() {
        return driverClassName;
    }

    public String getPoolName() {
        return poolName;
    }

    public int getMaximumPoolSize() {
        return maximumPoolSize;
    }

    public int getMinimumIdle() {
        return minimumIdle;
    }

    public Duration getConnectionTimeout() {
        return connectionTimeout;
    }

    public Duration getIdleTimeout() {
        return idleTimeout;
    }

    public Duration getMaxLifetime() {
        return maxLifetime;
    }

    public boolean isAutoCommit() {
        return autoCommit;
    }

    public boolean isReadOnly() {
        return readOnly;
    }

    /** Fluent builder for {@link PoolConfig}. */
    public static final class Builder {
        private final String jdbcUrl;
        private String username;
        private String password;
        private String driverClassName;
        private String poolName = "kobol-data";
        private int maximumPoolSize = 10;
        private Integer minimumIdle;
        private Duration connectionTimeout = Duration.ofSeconds(30);
        private Duration idleTimeout = Duration.ofMinutes(10);
        private Duration maxLifetime = Duration.ofMinutes(30);
        private boolean autoCommit = true;
        private boolean readOnly;

        private Builder(String jdbcUrl) {
            this.jdbcUrl = jdbcUrl;
        }

        public Builder username(String value) {
            this.username = value;
            return this;
        }

        public Builder password(String value) {
            this.password = value;
            return this;
        }

        public Builder driverClassName(String value) {
            this.driverClassName = value;
            return this;
        }

        public Builder poolName(String value) {
            this.poolName = value;
            return this;
        }

        public Builder maximumPoolSize(int value) {
            this.maximumPoolSize = value;
            return this;
        }

        public Builder minimumIdle(int value) {
            this.minimumIdle = value;
            return this;
        }

        public Builder connectionTimeout(Duration value) {
            this.connectionTimeout = value;
            return this;
        }

        public Builder idleTimeout(Duration value) {
            this.idleTimeout = value;
            return this;
        }

        public Builder maxLifetime(Duration value) {
            this.maxLifetime = value;
            return this;
        }

        public Builder autoCommit(boolean value) {
            this.autoCommit = value;
            return this;
        }

        public Builder readOnly(boolean value) {
            this.readOnly = value;
            return this;
        }

        public PoolConfig build() {
            return new PoolConfig(this);
        }
    }
}
