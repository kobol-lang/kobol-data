package org.kobol_lang.messaging.rabbitmq;

import com.github.fridujo.rabbitmq.mock.MockConnectionFactory;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import org.kobol_lang.messaging.MessageEnvelope;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.fail;

/** Shared fixtures for RabbitMQ adapter semantics tests. */
final class RabbitMqTestSupport {
    static final String QUEUE = "orders";
    static final String EXCHANGE = "orders.exchange";
    static final String ROUTING_KEY = "orders.created";

    private RabbitMqTestSupport() {
    }

    static MockConnectionFactory factory() {
        return new MockConnectionFactory();
    }

    static RabbitMqTopology topology(Duration retryDelay, int maxAttempts) {
        return RabbitMqTopology.builder(QUEUE, EXCHANGE, ROUTING_KEY)
            .retryDelay(retryDelay)
            .maxAttempts(maxAttempts)
            .build();
    }

    static RabbitMqSettings settings(RabbitMqTopology topology) {
        return RabbitMqSettings.builder(
                RabbitMqConnectionSettings.builder().build(),
                topology
            )
            .prefetch(10)
            .concurrency(1)
            .confirmTimeout(Duration.ofSeconds(2L))
            .shutdownTimeout(Duration.ofSeconds(2L))
            .build();
    }

    static RabbitMqConsumer consumer(
        RabbitMqSettings settings,
        MockConnectionFactory factory,
        org.kobol_lang.messaging.MessageHandler handler
    ) {
        return new RabbitMqConsumer(settings, handler, factory);
    }

    static MessageEnvelope envelope(String id) {
        return MessageEnvelope.builder(
                id,
                EXCHANGE,
                ("payload-" + id).getBytes(java.nio.charset.StandardCharsets.UTF_8),
                Instant.parse("2026-12-07T10:15:30Z")
            )
            .routingKey(ROUTING_KEY)
            .contentType("application/json")
            .headers(Collections.singletonMap("tenant", "acme"))
            .correlationId("corr-" + id)
            .causationId("cause-" + id)
            .build();
    }

    static long messageCount(MockConnectionFactory factory, String queue) {
        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {
            return channel.messageCount(queue);
        } catch (Exception failure) {
            throw new IllegalStateException("Queue count failed for " + queue, failure);
        }
    }

    static long messageCount(RabbitMqSettings settings, String queue) {
        try (Connection connection = settings.getConnection().factory().newConnection();
             Channel channel = connection.createChannel()) {
            return channel.messageCount(queue);
        } catch (Exception failure) {
            throw new IllegalStateException("Queue count failed for " + queue, failure);
        }
    }

    static void await(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3L);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (!condition.getAsBoolean()) {
            fail(description);
        }
    }
}
