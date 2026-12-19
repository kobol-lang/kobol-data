package org.kobol_lang.messaging;

import org.kobol_lang.data.InboxMessage;
import org.kobol_lang.data.OutboxMessage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessageEnvelopeTest {

    @Test
    void copiesPayloadAndHeadersOnConstruction() {
        byte[] payload = "body".getBytes(StandardCharsets.UTF_8);
        Map<String, String> headers = new LinkedHashMap<String, String>();
        headers.put("tenant", "acme");

        MessageEnvelope envelope = MessageEnvelope.builder("m-1", "orders", payload, Instant.EPOCH)
            .headers(headers)
            .build();

        payload[0] = 'X';
        headers.put("tenant", "other");

        assertArrayEquals("body".getBytes(StandardCharsets.UTF_8), envelope.getPayload());
        assertEquals("acme", envelope.getHeaders().get("tenant"));
        assertThrows(UnsupportedOperationException.class, () -> envelope.getHeaders().put("a", "b"));
        assertNotSame(payload, envelope.getPayload());
    }

    @Test
    void convertsFromOutboxMessageWithoutLosingMetadata() {
        Instant occurredAt = Instant.parse("2026-12-07T10:15:30Z");
        OutboxMessage outbox = OutboxMessage.builder(
                "m-1",
                "orders",
                "payload".getBytes(StandardCharsets.UTF_8),
                occurredAt
            )
            .key("order-42")
            .contentType("application/json")
            .headers(Collections.singletonMap("tenant", "acme"))
            .correlationId("corr-1")
            .causationId("cause-1")
            .aggregate("order", "42", 3L)
            .build();

        MessageEnvelope envelope = MessageEnvelope.from(outbox);

        assertEquals("m-1", envelope.getId());
        assertEquals("orders", envelope.getDestination());
        assertEquals("order-42", envelope.getRoutingKey());
        assertEquals("application/json", envelope.getContentType());
        assertEquals(occurredAt, envelope.getOccurredAt());
        assertEquals("corr-1", envelope.getCorrelationId());
        assertEquals("cause-1", envelope.getCausationId());
        assertEquals("acme", envelope.getHeaders().get("tenant"));
    }

    @Test
    void convertsToInboxMessageWithReceivedTimestamp() {
        Instant receivedAt = Instant.parse("2026-12-07T11:00:00Z");
        MessageEnvelope envelope = MessageEnvelope.builder(
                "m-1",
                "orders",
                "payload".getBytes(StandardCharsets.UTF_8),
                Instant.EPOCH
            )
            .routingKey("order-42")
            .contentType("application/json")
            .headers(Collections.singletonMap("tenant", "acme"))
            .build();

        InboxMessage inbox = envelope.toInboxMessage(receivedAt);

        assertEquals("m-1", inbox.getId());
        assertEquals("orders", inbox.getDestination());
        assertEquals("order-42", inbox.getKey());
        assertEquals(receivedAt, inbox.getReceivedAt());
        assertEquals("acme", inbox.getHeaders().get("tenant"));
    }

    @Test
    void rejectsMissingRequiredFields() {
        Instant now = Instant.EPOCH;
        assertThrows(IllegalArgumentException.class, () ->
            MessageEnvelope.builder("", "orders", new byte[0], now).build()
        );
        assertThrows(IllegalArgumentException.class, () ->
            MessageEnvelope.builder("m-1", " ", new byte[0], now).build()
        );
        assertThrows(NullPointerException.class, () ->
            MessageEnvelope.builder("m-1", "orders", null, now).build()
        );
        assertThrows(NullPointerException.class, () ->
            MessageEnvelope.builder("m-1", "orders", new byte[0], null).build()
        );
    }

    @Test
    void routingKeyIsOptional() {
        MessageEnvelope envelope = MessageEnvelope.builder(
            "m-1",
            "orders",
            new byte[0],
            Instant.EPOCH
        ).build();

        assertNull(envelope.getRoutingKey());
        assertEquals("application/octet-stream", envelope.getContentType());
        assertTrue(envelope.getHeaders().isEmpty());
    }
}
