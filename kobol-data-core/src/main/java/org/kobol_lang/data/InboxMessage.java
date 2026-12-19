package org.kobol_lang.data;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable inbox message used for consumer idempotency.
 *
 * <p>The message id is the deduplication key. A consumer applies the message
 * and its business work in one transaction; a duplicate id never runs the work
 * twice.
 */
public final class InboxMessage {
    private static final String DEFAULT_CONTENT_TYPE = "application/octet-stream";

    private final String id;
    private final String destination;
    private final String key;
    private final byte[] payload;
    private final String contentType;
    private final Map<String, String> headers;
    private final Instant receivedAt;
    private final String correlationId;
    private final String causationId;

    private InboxMessage(Builder builder) {
        this.id = Contracts.text(builder.id, "Message id");
        this.destination = Contracts.text(builder.destination, "Destination");
        this.key = builder.key;
        Contracts.nonNull(builder.payload, "Payload");
        this.payload = builder.payload.clone();
        this.contentType = Contracts.text(builder.contentType, "Content type");
        this.headers = frozenHeaders(builder.headers);
        this.receivedAt = Contracts.nonNull(builder.receivedAt, "Received at");
        this.correlationId = builder.correlationId;
        this.causationId = builder.causationId;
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

    /** Creates an inbox message from an outbox message and a receipt time. */
    public static InboxMessage from(OutboxMessage message, Instant receivedAt) {
        Contracts.nonNull(message, "Message");
        return builder(message.getId(), message.getDestination(), message.getPayload(), receivedAt)
            .key(message.getKey())
            .contentType(message.getContentType())
            .headers(message.getHeaders())
            .correlationId(message.getCorrelationId())
            .causationId(message.getCausationId())
            .build();
    }

    public static Builder builder(String id, String destination, byte[] payload, Instant receivedAt) {
        return new Builder(id, destination, payload, receivedAt);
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

    public Instant getReceivedAt() {
        return receivedAt;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public String getCausationId() {
        return causationId;
    }

    /** Fluent builder for {@link InboxMessage}. */
    public static final class Builder {
        private final String id;
        private final String destination;
        private final byte[] payload;
        private final Instant receivedAt;
        private String key;
        private String contentType = DEFAULT_CONTENT_TYPE;
        private Map<String, String> headers;
        private String correlationId;
        private String causationId;

        private Builder(String id, String destination, byte[] payload, Instant receivedAt) {
            this.id = id;
            this.destination = destination;
            this.payload = payload;
            this.receivedAt = receivedAt;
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

        public InboxMessage build() {
            return new InboxMessage(this);
        }
    }
}
