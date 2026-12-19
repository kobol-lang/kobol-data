package org.kobol_lang.data;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class InboxMessageTest {
    private static final Instant NOW = Instant.parse("2026-12-06T00:00:00Z");

    @Test
    void copiesOutboxFieldsAndFreezesPayload() {
        Map<String, String> headers = new LinkedHashMap<String, String>();
        headers.put("trace-id", "abc");
        OutboxMessage source = OutboxMessage.builder("m-1", "orders.accepted", new byte[] {1, 2, 3}, NOW)
            .key("order-1")
            .contentType("application/json")
            .headers(headers)
            .correlationId("correlation-1")
            .causationId("causation-1")
            .build();

        InboxMessage message = InboxMessage.from(source, NOW);

        assertEquals("m-1", message.getId());
        assertEquals("orders.accepted", message.getDestination());
        assertEquals("order-1", message.getKey());
        assertEquals("application/json", message.getContentType());
        assertEquals("abc", message.getHeaders().get("trace-id"));
        assertEquals("correlation-1", message.getCorrelationId());
        assertEquals("causation-1", message.getCausationId());
        assertEquals(NOW, message.getReceivedAt());
        assertArrayEquals(new byte[] {1, 2, 3}, message.getPayload());

        byte[] returned = message.getPayload();
        returned[0] = 9;
        assertArrayEquals(new byte[] {1, 2, 3}, message.getPayload());
        assertThrows(UnsupportedOperationException.class,
            () -> message.getHeaders().put("x", "y"));
    }

    @Test
    void requiresIdentityDestinationAndReceiptTime() {
        assertThrows(IllegalArgumentException.class,
            () -> InboxMessage.builder(" ", "orders", new byte[0], NOW).build());
        assertThrows(IllegalArgumentException.class,
            () -> InboxMessage.builder("m-1", " ", new byte[0], NOW).build());
        assertThrows(NullPointerException.class,
            () -> InboxMessage.builder("m-1", "orders", null, NOW).build());
        assertThrows(NullPointerException.class,
            () -> InboxMessage.builder("m-1", "orders", new byte[0], null).build());
    }

    @Test
    void leaseCarriesAttemptCountAndRejectsNegativeValues() {
        OutboxMessage message = OutboxMessage.builder("m-1", "orders", new byte[0], NOW).build();
        OutboxLease lease = new OutboxLease(message, "lease-1", NOW, 3);

        assertEquals(3, lease.getAttempts());
        assertThrows(IllegalArgumentException.class,
            () -> new OutboxLease(message, "lease-1", NOW, -1));
    }
}
