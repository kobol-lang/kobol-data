package org.kobol_lang.messaging.kafka;

import java.util.Objects;

/**
 * Topic names used by the adapter.
 *
 * <p>Records keep partition order only through an explicit record key. The
 * adapter uses {@link org.kobol_lang.messaging.MessageEnvelope#getRoutingKey()} as
 * that key. A missing routing key leaves ordering to the broker partitioner.
 */
public final class KafkaTopic {
    private static final int MAX_NAME_LENGTH = 249;

    private final String name;
    private final String deadLetterName;

    private KafkaTopic(Builder builder) {
        this.name = topicName(builder.name, "Topic");
        this.deadLetterName = topicName(builder.deadLetterName, "Dead-letter topic");
        if (name.equals(deadLetterName)) {
            throw new IllegalArgumentException("Dead-letter topic must differ from the topic");
        }
    }

    public static Builder builder(String name) {
        return new Builder(name);
    }

    public String getName() {
        return name;
    }

    public String getDeadLetterName() {
        return deadLetterName;
    }

    private static String topicName(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String trimmed = value.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException(label + " is required");
        }
        if (trimmed.length() > MAX_NAME_LENGTH) {
            throw new IllegalArgumentException(label + " must be at most " + MAX_NAME_LENGTH + " characters");
        }
        if (".".equals(trimmed) || "..".equals(trimmed)) {
            throw new IllegalArgumentException(label + " must not be '.' or '..'");
        }
        for (int index = 0; index < trimmed.length(); index++) {
            char character = trimmed.charAt(index);
            boolean allowed = (character >= 'a' && character <= 'z')
                || (character >= 'A' && character <= 'Z')
                || (character >= '0' && character <= '9')
                || character == '.'
                || character == '_'
                || character == '-';
            if (!allowed) {
                throw new IllegalArgumentException(
                    label + " contains an invalid character: '" + character + "'"
                );
            }
        }
        return trimmed;
    }

    /** Fluent builder for {@link KafkaTopic}. */
    public static final class Builder {
        private final String name;
        private String deadLetterName;

        private Builder(String name) {
            this.name = name;
            this.deadLetterName = name + ".dlq";
        }

        public Builder deadLetterName(String value) {
            this.deadLetterName = value;
            return this;
        }

        public KafkaTopic build() {
            return new KafkaTopic(this);
        }
    }
}
