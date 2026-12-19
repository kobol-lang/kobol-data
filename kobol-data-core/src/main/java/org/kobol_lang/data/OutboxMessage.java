package org.kobol_lang.data;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable outbox event.
 *
 * <p>The payload is copied on the way in and on the way out. Headers are a
 * bounded string map so the event stays serializable without vendor types.
 */
public final class OutboxMessage {
    private static final String DEFAULT_CONTENT_TYPE = "application/octet-stream";

    private final String id;
    private final String destination;
    private final String key;
    private final byte[] payload;
    private final String contentType;
    private final Map<String, String> headers;
    private final Instant occurredAt;
    private final String correlationId;
    private final String causationId;
    private final String aggregateType;
    private final String aggregateId;
    private final long aggregateVersion;

    private OutboxMessage(Builder builder) {
        this.id = Contracts.text(builder.id, "Message id");
        this.destination = Contracts.text(builder.destination, "Destination");
        this.key = builder.key;
        Contracts.nonNull(builder.payload, "Payload");
        this.payload = builder.payload.clone();
        this.contentType = Contracts.text(builder.contentType, "Content type");
        this.headers = frozenHeaders(builder.headers);
        this.occurredAt = Contracts.nonNull(builder.occurredAt, "Occurred at");
        this.correlationId = builder.correlationId;
        this.causationId = builder.causationId;
        this.aggregateType = builder.aggregateType;
        this.aggregateId = builder.aggregateId;
        this.aggregateVersion = Contracts.notNegative(builder.aggregateVersion, "Aggregate version");
    }

    private static Map<String, String> frozenHeaders(Map<String, String> values) {
        if (values == null || values.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> copy = new LinkedHashMap<String, String>();
        for (Map.Entry<String, String> entry : values.entrySet()) {
            String key = Contracts.text(entry.getKey(), "Header name");
            String value = Contracts.nonNull(entry.getValue(), "Header value");
            copy.put(key, value);
        }
        return Collections.unmodifiableMap(copy);
    }

    public static Builder builder(String id, String destination, byte[] payload, Instant occurredAt) {
        return new Builder(id, destination, payload, occurredAt);
    }

    public String getId() {
        return id;
    }

    public String getDestination() {
        return destination;
    }

    public String getKey() {
        return key;
    }

    public byte[] getPayload() {
        return payload.clone();
    }

    public String getContentType() {
        return contentType;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public String getCausationId() {
        return causationId;
    }

    public String getAggregateType() {
        return aggregateType;
    }

    public String getAggregateId() {
        return aggregateId;
    }

    public long getAggregateVersion() {
        return aggregateVersion;
    }

    /** Fluent builder for {@link OutboxMessage}. */
    public static final class Builder {
        private final String id;
        private final String destination;
        private final byte[] payload;
        private final Instant occurredAt;
        private String key;
        private String contentType = DEFAULT_CONTENT_TYPE;
        private Map<String, String> headers;
        private String correlationId;
        private String causationId;
        private String aggregateType;
        private String aggregateId;
        private long aggregateVersion;

        private Builder(String id, String destination, byte[] payload, Instant occurredAt) {
            this.id = id;
            this.destination = destination;
            this.payload = payload;
            this.occurredAt = occurredAt;
        }

        public Builder key(String value) {
            this.key = value;
            return this;
        }

        public Builder contentType(String value) {
            this.contentType = value;
            return this;
        }

        public Builder headers(Map<String, String> value) {
            this.headers = value;
            return this;
        }

        public Builder correlationId(String value) {
            this.correlationId = value;
            return this;
        }

        public Builder causationId(String value) {
            this.causationId = value;
            return this;
        }

        public Builder aggregate(String type, String id, long version) {
            this.aggregateType = type;
            this.aggregateId = id;
            this.aggregateVersion = version;
            return this;
        }

        public OutboxMessage build() {
            return new OutboxMessage(this);
        }
    }
}
