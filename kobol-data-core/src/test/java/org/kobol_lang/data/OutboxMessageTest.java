package org.kobol_lang.data;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboxMessageTest {
    private static final Instant NOW = Instant.parse("2026-12-04T00:00:00Z");

    @Test
    void copiesPayloadAndFreezesHeaders() {
        byte[] payload = new byte[] {1, 2, 3};
        Map<String, String> headers = new LinkedHashMap<String, String>();
        headers.put("trace-id", "abc");

        OutboxMessage message = OutboxMessage.builder("m-1", "orders.accepted", payload, NOW)
            .headers(headers)
            .build();

        payload[0] = 9;
        headers.put("trace-id", "changed");

        assertArrayEquals(new byte[] {1, 2, 3}, message.getPayload());
        assertEquals("abc", message.getHeaders().get("trace-id"));
        assertThrows(UnsupportedOperationException.class,
            () -> message.getHeaders().put("x", "y"));

        byte[] returned = message.getPayload();
        returned[0] = 7;
        assertArrayEquals(new byte[] {1, 2, 3}, message.getPayload());
    }

    @Test
    void requiresIdentityAndDestination() {
        assertThrows(IllegalArgumentException.class,
            () -> OutboxMessage.builder(" ", "orders", new byte[0], NOW).build());
        assertThrows(IllegalArgumentException.class,
            () -> OutboxMessage.builder("m-1", " ", new byte[0], NOW).build());
        assertThrows(NullPointerException.class,
            () -> OutboxMessage.builder("m-1", "orders", null, NOW).build());
        assertThrows(NullPointerException.class,
            () -> OutboxMessage.builder("m-1", "orders", new byte[0], null).build());
    }

    @Test
    void carriesAggregateVersion() {
        OutboxMessage message = OutboxMessage.builder("m-1", "orders", new byte[0], NOW)
            .aggregate("Order", "o-1", 3L)
            .key("o-1")
            .build();

        assertEquals("Order", message.getAggregateType());
        assertEquals("o-1", message.getAggregateId());
        assertEquals(3L, message.getAggregateVersion());
        assertEquals("o-1", message.getKey());
    }

    @Test
    void failureAndLeaseValidateTheirInputs() {
        OutboxMessage message = OutboxMessage.builder("m-1", "orders", new byte[0], NOW).build();
        Failure failure = new Failure(ErrorCategory.RETRYABLE, "broker unavailable", NOW);

        assertTrue(failure.isRetryable());
        assertEquals("broker unavailable", failure.getMessage());

        OutboxLease lease = new OutboxLease(message, "lease-1", NOW);
        assertEquals("lease-1", lease.getLeaseId());

        assertThrows(IllegalArgumentException.class,
            () -> new Failure(ErrorCategory.TERMINAL, " ", NOW));
        assertThrows(IllegalArgumentException.class,
            () -> new OutboxLease(message, " ", NOW));
    }
}
