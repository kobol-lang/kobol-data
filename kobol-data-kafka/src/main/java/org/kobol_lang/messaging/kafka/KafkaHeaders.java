package org.kobol_lang.messaging.kafka;

import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessageHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Maps a {@link MessageEnvelope} to Kafka record headers and back.
 *
 * <p>The record key is the envelope routing key. Kafka preserves order only per
 * partition, so two messages keep their order only when they share a key.
 */
final class KafkaHeaders {
    static final String CONTENT_TYPE = "kobol-content-type";
    static final String OCCURRED_AT = "kobol-occurred-at";

    static final String DLQ_ORIGINAL_TOPIC = "kobol-dlq-original-topic";
    static final String DLQ_ORIGINAL_PARTITION = "kobol-dlq-original-partition";
    static final String DLQ_ORIGINAL_OFFSET = "kobol-dlq-original-offset";
    static final String DLQ_ORIGINAL_KEY = "kobol-dlq-original-key-base64";
    static final String DLQ_MESSAGE_ID = "kobol-dlq-message-id";
    static final String DLQ_ATTEMPTS = "kobol-dlq-attempts";
    static final String DLQ_REASON = "kobol-dlq-reason";
    static final String DLQ_ERROR = "kobol-dlq-error";

    private static final String DEFAULT_CONTENT_TYPE = "application/octet-stream";

    private static final Set<String> RESERVED = Collections.unmodifiableSet(
        new LinkedHashSet<String>(java.util.Arrays.asList(
            MessageHeaders.ATTEMPTS,
            MessageHeaders.MESSAGE_ID,
            MessageHeaders.CORRELATION_ID,
            MessageHeaders.CAUSATION_ID,
            CONTENT_TYPE,
            OCCURRED_AT
        ))
    );

    private KafkaHeaders() {
    }

    static ProducerRecord<byte[], byte[]> toRecord(String topic, MessageEnvelope message, int attempts) {
        RecordHeaders headers = new RecordHeaders();
        put(headers, MessageHeaders.MESSAGE_ID, message.getId());
        put(headers, MessageHeaders.ATTEMPTS, Integer.toString(attempts));
        put(headers, CONTENT_TYPE, message.getContentType());
        put(headers, OCCURRED_AT, message.getOccurredAt().toString());
        putIfPresent(headers, MessageHeaders.CORRELATION_ID, message.getCorrelationId());
        putIfPresent(headers, MessageHeaders.CAUSATION_ID, message.getCausationId());
        for (Map.Entry<String, String> entry : message.getHeaders().entrySet()) {
            if (!RESERVED.contains(entry.getKey())) {
                put(headers, entry.getKey(), entry.getValue());
            }
        }
        return new ProducerRecord<byte[], byte[]>(
            topic,
            null,
            key(message.getRoutingKey()),
            message.getPayload(),
            headers
        );
    }

    static MessageEnvelope from(ConsumerRecord<byte[], byte[]> record) {
        String id = text(header(record.headers(), MessageHeaders.MESSAGE_ID));
        if (id == null) {
            throw new IllegalArgumentException("Kafka record has no message id header");
        }
        String occurredAt = text(header(record.headers(), OCCURRED_AT));
        if (occurredAt == null) {
            throw new IllegalArgumentException("Kafka record has no occurred-at header");
        }
        Instant instant;
        try {
            instant = Instant.parse(occurredAt);
        } catch (DateTimeParseException failure) {
            throw new IllegalArgumentException("Kafka record has an invalid occurred-at header", failure);
        }

        MessageEnvelope.Builder builder = MessageEnvelope.builder(
                id,
                record.topic(),
                record.value() == null ? new byte[0] : record.value(),
                instant
            )
            .routingKey(record.key() == null ? null : new String(record.key(), StandardCharsets.UTF_8))
            .contentType(defaultIfBlank(text(header(record.headers(), CONTENT_TYPE)), DEFAULT_CONTENT_TYPE))
            .headers(customHeaders(record.headers()));

        String correlationId = text(header(record.headers(), MessageHeaders.CORRELATION_ID));
        if (correlationId != null) {
            builder.correlationId(correlationId);
        }
        String causationId = text(header(record.headers(), MessageHeaders.CAUSATION_ID));
        if (causationId != null) {
            builder.causationId(causationId);
        }
        return builder.build();
    }

    static String messageId(ConsumerRecord<byte[], byte[]> record) {
        String id = text(header(record.headers(), MessageHeaders.MESSAGE_ID));
        return id == null || id.isEmpty() ? null : id;
    }

    static int attempts(ConsumerRecord<byte[], byte[]> record) {
        String value = text(header(record.headers(), MessageHeaders.ATTEMPTS));
        if (value == null) {
            return 0;
        }
        try {
            int attempts = Integer.parseInt(value);
            return Math.max(0, attempts);
        } catch (NumberFormatException ignored) {
            return 0;
        }
    }

    static RecordHeaders deadLetterHeaders(
        ConsumerRecord<byte[], byte[]> record,
        int attempts,
        String reason,
        Throwable failure
    ) {
        RecordHeaders headers = new RecordHeaders();
        for (Header header : record.headers()) {
            headers.add(header.key(), header.value());
        }
        put(headers, DLQ_ORIGINAL_TOPIC, record.topic());
        put(headers, DLQ_ORIGINAL_PARTITION, Integer.toString(record.partition()));
        put(headers, DLQ_ORIGINAL_OFFSET, Long.toString(record.offset()));
        if (record.key() != null) {
            put(headers, DLQ_ORIGINAL_KEY, Base64.getEncoder().encodeToString(record.key()));
        }
        putIfPresent(headers, DLQ_MESSAGE_ID, messageId(record));
        put(headers, DLQ_ATTEMPTS, Integer.toString(attempts));
        put(headers, DLQ_REASON, reason);
        if (failure != null) {
            put(headers, DLQ_ERROR, failure.getClass().getName());
        }
        return headers;
    }

    private static Map<String, String> customHeaders(Headers headers) {
        Map<String, String> custom = new LinkedHashMap<String, String>();
        for (Header header : headers) {
            if (!RESERVED.contains(header.key()) && header.value() != null) {
                custom.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
            }
        }
        return custom;
    }

    private static byte[] key(String routingKey) {
        return routingKey == null ? null : routingKey.getBytes(StandardCharsets.UTF_8);
    }

    private static String header(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        return header == null || header.value() == null
            ? null
            : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static void put(Headers headers, String name, String value) {
        headers.add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }

    private static void putIfPresent(Headers headers, String name, String value) {
        if (value != null && !value.trim().isEmpty()) {
            put(headers, name, value);
        }
    }

    private static String text(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : value;
    }

    private static String defaultIfBlank(String value, String fallback) {
        return value == null || value.trim().isEmpty() ? fallback : value;
    }
}
