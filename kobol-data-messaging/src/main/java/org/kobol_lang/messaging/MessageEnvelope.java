package org.kobol_lang.messaging;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable transport-neutral message envelope.
 *
 * <p>{@code destination} names the logical target, for example a RabbitMQ
 * exchange. {@code routingKey} narrows the target and carries the partition key
 * used by the outbox. The payload and headers are copied so a caller cannot
 * mutate a message after publish.
 */
public final class MessageEnvelope {
    private static final String DEFAULT_CONTENT_TYPE = "application/octet-stream";

    private final String id;
    private final String destination;
    private final String routingKey;
    private final byte[] payload;
    private final String contentType;
    private final Map<String, String> headers;
    private final Instant occurredAt;
    private final String correlationId;
    private final String causationId;

    private MessageEnvelope(Builder builder) {
        this.id = MessagingContracts.text(builder.id, "Message id");
        this.destination = MessagingContracts.text(builder.destination, "Destination");
        this.routingKey = builder.routingKey;
        MessagingContracts.nonNull(builder.payload, "Payload");
        this.payload = builder.payload.clone();
        this.contentType = MessagingContracts.text(builder.contentType, "Content type");
        this.headers = frozenHeaders(builder.headers);
        this.occurredAt = MessagingContracts.nonNull(builder.occurredAt, "Occurred at");
        this.correlationId = builder.correlationId;
        this.causationId = builder.causationId;
    }

    /** Creates an envelope from an outbox record. */
    public static MessageEnvelope from(org.kobol_lang.data.OutboxMessage message) {
        MessagingContracts.nonNull(message, "Outbox message");
        return builder(
                message.getId(),
                message.getDestination(),
                message.getPayload(),
                message.getOccurredAt()
            )
            .routingKey(message.getKey())
            .contentType(message.getContentType())
            .headers(message.getHeaders())
            .correlationId(message.getCorrelationId())
            .causationId(message.getCausationId())
            .build();
    }

    /** Converts this envelope into an inbox row for idempotent consumption. */
    public org.kobol_lang.data.InboxMessage toInboxMessage(Instant receivedAt) {
        return org.kobol_lang.data.InboxMessage.builder(id, destination, payload, receivedAt)
            .key(routingKey)
            .contentType(contentType)
            .headers(headers)
            .correlationId(correlationId)
            .causationId(causationId)
            .build();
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

    /** Routing key, or {@code null} when the destination routes without one. */
    public String getRoutingKey() {
        return routingKey;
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

    private static Map<String, String> frozenHeaders(Map<String, String> values) {
        if (values == null || values.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> copy = new LinkedHashMap<String, String>();
        for (Map.Entry<String, String> entry : values.entrySet()) {
            copy.put(
                MessagingContracts.text(entry.getKey(), "Header name"),
                MessagingContracts.nonNull(entry.getValue(), "Header value")
            );
        }
        return Collections.unmodifiableMap(copy);
    }

    /** Fluent builder for {@link MessageEnvelope}. */
    public static final class Builder {
        private final String id;
        private final String destination;
        private final byte[] payload;
        private final Instant occurredAt;
        private String routingKey;
        private String contentType = DEFAULT_CONTENT_TYPE;
        private Map<String, String> headers;
        private String correlationId;
        private String causationId;

        private Builder(String id, String destination, byte[] payload, Instant occurredAt) {
            this.id = id;
            this.destination = destination;
            this.payload = payload;
            this.occurredAt = occurredAt;
        }

        public Builder routingKey(String value) {
            this.routingKey = value;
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

        public MessageEnvelope build() {
            return new MessageEnvelope(this);
        }
    }
}
