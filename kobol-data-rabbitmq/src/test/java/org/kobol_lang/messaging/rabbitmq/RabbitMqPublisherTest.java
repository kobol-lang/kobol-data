package org.kobol_lang.messaging.rabbitmq;

import com.github.fridujo.rabbitmq.mock.MockConnectionFactory;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.OutboxMessage;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessagingException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RabbitMqPublisherTest {

    @Test
    void publishWaitsForConfirmAndPreservesEnvelopeMetadata() {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqSettings settings = RabbitMqTestSupport.settings(
            RabbitMqTestSupport.topology(Duration.ofSeconds(30L), 3)
        );

        try (RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory)) {
            publisher.publish(RabbitMqTestSupport.envelope("m-1"));
        }

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {
            GetResponse response = channel.basicGet(RabbitMqTestSupport.QUEUE, true);
            assertNotNull(response);
            assertEquals("m-1", response.getProps().getMessageId());
            assertEquals("application/json", response.getProps().getContentType());
            assertEquals("corr-m-1", response.getProps().getCorrelationId());
            assertEquals(
                Instant.parse("2026-12-07T10:15:30Z").toEpochMilli(),
                response.getProps().getTimestamp().getTime()
            );
            Map<String, Object> headers = response.getProps().getHeaders();
            assertEquals("acme", headers.get("tenant"));
            assertEquals("m-1", headers.get("kobol-message-id"));
            assertEquals("corr-m-1", headers.get("kobol-correlation-id"));
            assertEquals("cause-m-1", headers.get("kobol-causation-id"));
            assertArrayEquals(
                "payload-m-1".getBytes(StandardCharsets.UTF_8),
                response.getBody()
            );
            assertEquals(0L, channel.messageCount(RabbitMqTestSupport.QUEUE));
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    @Test
    void publishesOutboxMessageThroughDispatcher() {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqSettings settings = RabbitMqTestSupport.settings(
            RabbitMqTestSupport.topology(Duration.ofSeconds(30L), 3)
        );
        OutboxMessage outbox = OutboxMessage.builder(
                "m-2",
                RabbitMqTestSupport.EXCHANGE,
                "outbox".getBytes(StandardCharsets.UTF_8),
                Instant.EPOCH
            )
            .key(RabbitMqTestSupport.ROUTING_KEY)
            .headers(Collections.singletonMap("tenant", "acme"))
            .build();

        try (RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory)) {
            new RabbitMqOutboxDispatcher(publisher).dispatch(outbox);
        }

        assertEquals(1L, RabbitMqTestSupport.messageCount(factory, RabbitMqTestSupport.QUEUE));
    }

    @Test
    void closedPublisherRejectsFurtherPublishes() {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqSettings settings = RabbitMqTestSupport.settings(
            RabbitMqTestSupport.topology(Duration.ofSeconds(30L), 3)
        );
        RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
        publisher.close();

        assertTrue(publisher.isClosed());
        MessagingException failure = assertThrows(
            MessagingException.class,
            () -> publisher.publish(RabbitMqTestSupport.envelope("m-3"))
        );
        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
    }

    @Test
    void rejectsMissingMessage() {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqSettings settings = RabbitMqTestSupport.settings(
            RabbitMqTestSupport.topology(Duration.ofSeconds(30L), 3)
        );
        RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
        try {
            assertThrows(NullPointerException.class, () -> publisher.publish(null));
        } finally {
            publisher.close();
        }
    }
}
