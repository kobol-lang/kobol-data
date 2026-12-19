package org.kobol_lang.messaging.kafka;

import org.kobol_lang.data.OutboxMessage;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessagePublisher;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class KafkaOutboxDispatcherTest {

    @Test
    void outboxMessageBecomesKafkaEnvelopeWithoutLosingMetadata() {
        AtomicReference<MessageEnvelope> published = new AtomicReference<MessageEnvelope>();
        MessagePublisher publisher = new MessagePublisher() {
            @Override
            public void publish(MessageEnvelope message) {
                published.set(message);
            }
        };
        KafkaOutboxDispatcher dispatcher = new KafkaOutboxDispatcher(publisher);
        OutboxMessage message = OutboxMessage.builder(
                "m-9",
                KafkaTestSupport.TOPIC,
                "payload".getBytes(StandardCharsets.UTF_8),
                Instant.parse("2026-12-08T10:00:00Z")
            )
            .key("order-9")
            .contentType("application/json")
            .headers(Collections.singletonMap("tenant", "acme"))
            .correlationId("corr-9")
            .causationId("cause-9")
            .build();

        dispatcher.dispatch(message);

        MessageEnvelope envelope = published.get();
        assertNotNull(envelope);
        assertEquals("m-9", envelope.getId());
        assertEquals("order-9", envelope.getRoutingKey());
        assertEquals("application/json", envelope.getContentType());
        assertEquals("acme", envelope.getHeaders().get("tenant"));
        assertEquals("corr-9", envelope.getCorrelationId());
        assertEquals("cause-9", envelope.getCausationId());
        assertArrayEquals("payload".getBytes(StandardCharsets.UTF_8), envelope.getPayload());
    }
}
