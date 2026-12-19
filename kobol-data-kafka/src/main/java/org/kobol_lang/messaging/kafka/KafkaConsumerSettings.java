package org.kobol_lang.messaging.kafka;

import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Consumer settings for one group member.
 *
 * <p>Auto-commit is always off. Offsets are committed synchronously only after
 * the handler returns {@code ACK}, or after a poison message is safely written
 * to the dead-letter topic. The cooperative sticky assignor avoids the eager
 * stop-the-world rebalance and never grants one partition to two members.
 */
public final class KafkaConsumerSettings {
    private static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(500L);
    private static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(30L);
    private static final Duration DEFAULT_COMMIT_TIMEOUT = Duration.ofSeconds(10L);
    private static final Duration DEFAULT_RETRY_BACKOFF = Duration.ofSeconds(1L);
    private static final int DEFAULT_MAX_ATTEMPTS = 5;
    private static final int DEFAULT_MAX_CONSECUTIVE_FAILURES = 5;
    private static final int DEFAULT_MAX_POLL_RECORDS = 100;
    private static final String DEFAULT_OFFSET_RESET = "earliest";
    private static final String DEFAULT_ISOLATION = "read_committed";

    private final KafkaConnectionSettings connection;
    private final KafkaTopic topic;
    private final String groupId;
    private final String autoOffsetReset;
    private final String isolationLevel;
    private final Duration pollTimeout;
    private final Duration shutdownTimeout;
    private final Duration commitTimeout;
    private final Duration retryBackoff;
    private final int maxAttempts;
    private final int maxConsecutiveFailures;
    private final int maxPollRecords;

    private KafkaConsumerSettings(Builder builder) {
        this.connection = Objects.requireNonNull(builder.connection, "Connection settings are required");
        this.topic = Objects.requireNonNull(builder.topic, "Topic is required");
        this.groupId = text(builder.groupId, "Consumer group id");
        this.autoOffsetReset = choice(builder.autoOffsetReset, "Auto offset reset", "earliest", "latest", "none");
        this.isolationLevel = choice(builder.isolationLevel, "Isolation level", "read_committed", "read_uncommitted");
        this.pollTimeout = positive(builder.pollTimeout, "Poll timeout");
        this.shutdownTimeout = positive(builder.shutdownTimeout, "Shutdown timeout");
        this.commitTimeout = positive(builder.commitTimeout, "Commit timeout");
        this.retryBackoff = nonNegative(builder.retryBackoff, "Retry backoff");
        this.maxAttempts = positive(builder.maxAttempts, "Max attempts");
        this.maxConsecutiveFailures = positive(builder.maxConsecutiveFailures, "Max consecutive failures");
        this.maxPollRecords = positive(builder.maxPollRecords, "Max poll records");
    }

    public static Builder builder(KafkaConnectionSettings connection, KafkaTopic topic, String groupId) {
        return new Builder(connection, topic, groupId);
    }

    public KafkaConnectionSettings getConnection() {
        return connection;
    }

    public KafkaTopic getTopic() {
        return topic;
    }

    public String getGroupId() {
        return groupId;
    }

    public String getAutoOffsetReset() {
        return autoOffsetReset;
    }

    public String getIsolationLevel() {
        return isolationLevel;
    }

    public Duration getPollTimeout() {
        return pollTimeout;
    }

    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    public Duration getCommitTimeout() {
        return commitTimeout;
    }

    public Duration getRetryBackoff() {
        return retryBackoff;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public int getMaxConsecutiveFailures() {
        return maxConsecutiveFailures;
    }

    public int getMaxPollRecords() {
        return maxPollRecords;
    }

    Map<String, Object> toConsumerProperties() {
        Map<String, Object> properties = connection.baseProperties();
        properties.put("group.id", groupId);
        properties.put("enable.auto.commit", "false");
        properties.put("auto.offset.reset", autoOffsetReset);
        properties.put("isolation.level", isolationLevel);
        properties.put("key.deserializer", ByteArrayDeserializer.class.getName());
        properties.put("value.deserializer", ByteArrayDeserializer.class.getName());
        properties.put("max.poll.records", Integer.toString(maxPollRecords));
        properties.put("partition.assignment.strategy", CooperativeStickyAssignor.class.getName());
        return properties;
    }

    private static String text(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    private static String choice(String value, String name, String... allowed) {
        String normalized = text(value, name).toLowerCase(Locale.ROOT);
        for (String candidate : allowed) {
            if (candidate.equals(normalized)) {
                return normalized;
            }
        }
        throw new IllegalArgumentException(name + " must be one of " + java.util.Arrays.toString(allowed));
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

    private static int positive(int value, String name) {
        if (value < 1) {
            throw new IllegalArgumentException(name + " must be at least 1");
        }
        return value;
    }

    /** Fluent builder for {@link KafkaConsumerSettings}. */
    public static final class Builder {
        private final KafkaConnectionSettings connection;
        private final KafkaTopic topic;
        private final String groupId;
        private String autoOffsetReset = DEFAULT_OFFSET_RESET;
        private String isolationLevel = DEFAULT_ISOLATION;
        private Duration pollTimeout = DEFAULT_POLL_TIMEOUT;
        private Duration shutdownTimeout = DEFAULT_SHUTDOWN_TIMEOUT;
        private Duration commitTimeout = DEFAULT_COMMIT_TIMEOUT;
        private Duration retryBackoff = DEFAULT_RETRY_BACKOFF;
        private int maxAttempts = DEFAULT_MAX_ATTEMPTS;
        private int maxConsecutiveFailures = DEFAULT_MAX_CONSECUTIVE_FAILURES;
        private int maxPollRecords = DEFAULT_MAX_POLL_RECORDS;

        private Builder(KafkaConnectionSettings connection, KafkaTopic topic, String groupId) {
            this.connection = connection;
            this.topic = topic;
            this.groupId = groupId;
        }

        public Builder autoOffsetReset(String value) {
            this.autoOffsetReset = value;
            return this;
        }

        public Builder isolationLevel(String value) {
            this.isolationLevel = value;
            return this;
        }

        public Builder pollTimeout(Duration value) {
            this.pollTimeout = value;
            return this;
        }

        public Builder shutdownTimeout(Duration value) {
            this.shutdownTimeout = value;
            return this;
        }

        public Builder commitTimeout(Duration value) {
            this.commitTimeout = value;
            return this;
        }

        public Builder retryBackoff(Duration value) {
            this.retryBackoff = value;
            return this;
        }

        public Builder maxAttempts(int value) {
            this.maxAttempts = value;
            return this;
        }

        public Builder maxConsecutiveFailures(int value) {
            this.maxConsecutiveFailures = value;
            return this;
        }

        public Builder maxPollRecords(int value) {
            this.maxPollRecords = value;
            return this;
        }

        public KafkaConsumerSettings build() {
            return new KafkaConsumerSettings(this);
        }
    }
}
