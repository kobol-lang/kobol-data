package org.kobol_lang.messaging.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Envelope;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessageHeaders;

import java.time.Instant;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;

/** Converts between Kobol envelopes and AMQP properties and headers. */
final class RabbitMqHeaders {
    private RabbitMqHeaders() {
    }

    static AMQP.BasicProperties toProperties(MessageEnvelope message) {
        Map<String, Object> headers = new LinkedHashMap<String, Object>();
        for (Map.Entry<String, String> entry : message.getHeaders().entrySet()) {
            headers.put(entry.getKey(), entry.getValue());
        }
        headers.put(MessageHeaders.MESSAGE_ID, message.getId());
        if (message.getCorrelationId() != null) {
            headers.put(MessageHeaders.CORRELATION_ID, message.getCorrelationId());
        }
        if (message.getCausationId() != null) {
            headers.put(MessageHeaders.CAUSATION_ID, message.getCausationId());
        }
        return new AMQP.BasicProperties.Builder()
            .messageId(message.getId())
            .contentType(message.getContentType())
            .correlationId(message.getCorrelationId())
            .timestamp(new Date(message.getOccurredAt().toEpochMilli()))
            .deliveryMode(2)
            .headers(headers)
            .build();
    }

    static AMQP.BasicProperties toProperties(MessageEnvelope message, int attempts) {
        if (attempts < 0) {
            throw new IllegalArgumentException("Attempts must not be negative");
        }
        Map<String, Object> headers = new LinkedHashMap<String, Object>();
        for (Map.Entry<String, String> entry : message.getHeaders().entrySet()) {
            headers.put(entry.getKey(), entry.getValue());
        }
        headers.put(MessageHeaders.MESSAGE_ID, message.getId());
        headers.put(MessageHeaders.ATTEMPTS, Integer.toString(attempts));
        if (message.getCorrelationId() != null) {
            headers.put(MessageHeaders.CORRELATION_ID, message.getCorrelationId());
        }
        if (message.getCausationId() != null) {
            headers.put(MessageHeaders.CAUSATION_ID, message.getCausationId());
        }
        return new AMQP.BasicProperties.Builder()
            .messageId(message.getId())
            .contentType(message.getContentType())
            .correlationId(message.getCorrelationId())
            .timestamp(new Date(message.getOccurredAt().toEpochMilli()))
            .deliveryMode(2)
            .headers(headers)
            .build();
    }

    static MessageEnvelope from(
        Envelope envelope,
        AMQP.BasicProperties properties,
        byte[] body,
        String defaultExchange,
        Instant now
    ) {
        String id = text(properties.getMessageId());
        if (id == null) {
            id = header(properties, MessageHeaders.MESSAGE_ID);
        }
        if (id == null) {
            return null;
        }
        String destination = text(envelope.getExchange());
        if (destination == null) {
            destination = defaultExchange;
        }
        String correlationId = text(properties.getCorrelationId());
        if (correlationId == null) {
            correlationId = header(properties, MessageHeaders.CORRELATION_ID);
        }
        String causationId = header(properties, MessageHeaders.CAUSATION_ID);
        Instant occurredAt = now;
        Date timestamp = properties.getTimestamp();
        if (timestamp != null) {
            occurredAt = timestamp.toInstant();
        }

        return MessageEnvelope.builder(id, destination, body, occurredAt)
            .routingKey(text(envelope.getRoutingKey()))
            .contentType(contentType(properties))
            .headers(stringHeaders(properties))
            .correlationId(correlationId)
            .causationId(causationId)
            .build();
    }

    static int attempts(AMQP.BasicProperties properties) {
        String value = header(properties, MessageHeaders.ATTEMPTS);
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

    private static Map<String, String> stringHeaders(AMQP.BasicProperties properties) {
        Map<String, Object> source = properties.getHeaders();
        if (source == null || source.isEmpty()) {
            return null;
        }
        Map<String, String> headers = new LinkedHashMap<String, String>();
        for (Map.Entry<String, Object> entry : source.entrySet()) {
            Object value = entry.getValue();
            if (value instanceof String) {
                headers.put(entry.getKey(), (String) value);
            } else if (value instanceof Number || value instanceof Boolean) {
                headers.put(entry.getKey(), String.valueOf(value));
            }
        }
        return headers;
    }

    private static String contentType(AMQP.BasicProperties properties) {
        String value = text(properties.getContentType());
        return value == null ? "application/octet-stream" : value;
    }

    private static String header(AMQP.BasicProperties properties, String name) {
        Map<String, Object> headers = properties.getHeaders();
        if (headers == null) {
            return null;
        }
        Object value = headers.get(name);
        if (value == null) {
            return null;
        }
        String text = String.valueOf(value);
        return text.trim().isEmpty() ? null : text;
    }

    private static String text(String value) {
        return value == null || value.trim().isEmpty() ? null : value;
    }
}
