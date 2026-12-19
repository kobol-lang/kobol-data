package org.kobol_lang.messaging.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.MessageHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Acceptance checks against a real RabbitMQ broker.
 *
 * <p>Set {@code KOBOL_RABBITMQ_URL} to an AMQP URI to enable these tests. CI
 * provides the broker service; local runs skip them when no broker exists.
 */
@EnabledIfEnvironmentVariable(named = "KOBOL_RABBITMQ_URL", matches = ".+")
class RabbitMqContractTest {

    @BeforeAll
    static void waitForBroker() {
        RabbitMqTestSupport.awaitBroker(
            RabbitMqConnectionSettings.fromUri(System.getenv("KOBOL_RABBITMQ_URL"))
        );
    }

    @Test
    void publishesConsumesRetriesThenAcknowledges() throws Exception {
        RabbitMqTopology topology = topology();
        RabbitMqSettings settings = settings(topology, Duration.ofMillis(500L), 3);
        AtomicInteger deliveries = new AtomicInteger();
        CountDownLatch acknowledged = new CountDownLatch(1);
        MessageHandler handler = message -> {
            if (deliveries.incrementAndGet() == 1) {
                return Acknowledgement.RETRY;
            }
            acknowledged.countDown();
            return Acknowledgement.ACK;
        };

        try {
            RabbitMqPublisher publisher = new RabbitMqPublisher(settings);
            RabbitMqConsumer consumer = new RabbitMqConsumer(settings, handler);
            try {
                consumer.start();
                publisher.publish(RabbitMqTestSupport.envelope(
                    "m-" + UUID.randomUUID(),
                    topology.getExchange(),
                    topology.getRoutingKey()
                ));

                assertTrue(acknowledged.await(15L, TimeUnit.SECONDS));
                assertEquals(2, deliveries.get());
                RabbitMqTestSupport.await(
                    () -> RabbitMqTestSupport.messageCount(settings, topology.getQueue()) == 0L,
                    "Acknowledged message must leave the main queue"
                );
                assertEquals(0L, RabbitMqTestSupport.messageCount(settings, topology.getRetryQueue()));
                assertEquals(0L, RabbitMqTestSupport.messageCount(settings, topology.getDeadLetterQueue()));
            } finally {
                consumer.close();
                publisher.close();
            }

            try (Connection connection = settings.getConnection().factory().newConnection();
                 Channel channel = connection.createChannel()) {
                assertEquals(0L, channel.consumerCount(topology.getQueue()));
            }
        } finally {
            delete(settings, topology);
        }
    }

    @Test
    void rejectedMessageReachesDeadLetterQueue() throws Exception {
        RabbitMqTopology topology = topology();
        RabbitMqSettings settings = settings(topology, Duration.ofSeconds(30L), 3);
        CountDownLatch processed = new CountDownLatch(1);
        MessageHandler handler = message -> {
            processed.countDown();
            return Acknowledgement.REJECT;
        };

        try {
            RabbitMqPublisher publisher = new RabbitMqPublisher(settings);
            RabbitMqConsumer consumer = new RabbitMqConsumer(settings, handler);
            try {
                consumer.start();
                publisher.publish(RabbitMqTestSupport.envelope(
                    "m-" + UUID.randomUUID(),
                    topology.getExchange(),
                    topology.getRoutingKey()
                ));

                assertTrue(processed.await(15L, TimeUnit.SECONDS));
                RabbitMqTestSupport.await(
                    () -> RabbitMqTestSupport.messageCount(settings, topology.getDeadLetterQueue()) == 1L,
                    "Rejected message must reach the dead-letter queue"
                );
                assertEquals(0L, RabbitMqTestSupport.messageCount(settings, topology.getQueue()));
                assertEquals(0L, RabbitMqTestSupport.messageCount(settings, topology.getRetryQueue()));
            } finally {
                consumer.close();
                publisher.close();
            }
        } finally {
            delete(settings, topology);
        }
    }

    @Test
    void shutdownDrainsAcceptedWorkWithinDeadline() throws Exception {
        RabbitMqTopology topology = topology();
        RabbitMqSettings settings = settings(topology, Duration.ofSeconds(30L), 3);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        MessageHandler handler = message -> {
            entered.countDown();
            try {
                release.await(15L, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            completed.countDown();
            return Acknowledgement.ACK;
        };

        try {
            RabbitMqPublisher publisher = new RabbitMqPublisher(settings);
            RabbitMqConsumer consumer = new RabbitMqConsumer(settings, handler);
            try {
                consumer.start();
                publisher.publish(RabbitMqTestSupport.envelope(
                    "m-" + UUID.randomUUID(),
                    topology.getExchange(),
                    topology.getRoutingKey()
                ));
                assertTrue(entered.await(15L, TimeUnit.SECONDS));

                AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
                Thread closer = new Thread(() -> {
                    try {
                        consumer.close();
                    } catch (Throwable thrown) {
                        failure.set(thrown);
                    }
                });
                closer.start();
                Thread.sleep(200L);
                assertTrue(closer.isAlive(), "Close must wait for accepted work");
                release.countDown();
                closer.join(10000L);

                assertTrue(!closer.isAlive(), "Close must finish within the deadline");
                assertNull(failure.get());
                assertTrue(completed.await(1L, TimeUnit.SECONDS));
                assertEquals(0, consumer.getInFlight());
            } finally {
                release.countDown();
                consumer.close();
                publisher.close();
            }
        } finally {
            delete(settings, topology);
        }
    }

    private static RabbitMqTopology topology() {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        return RabbitMqTopology.builder(
                "kobol.orders." + suffix,
                "kobol.orders.ex." + suffix,
                "created"
            )
            .retryDelay(Duration.ofMillis(500L))
            .maxAttempts(3)
            .build();
    }

    private static RabbitMqSettings settings(
        RabbitMqTopology topology,
        Duration retryDelay,
        int maxAttempts
    ) {
        RabbitMqTopology bounded = RabbitMqTopology.builder(
                topology.getQueue(),
                topology.getExchange(),
                topology.getRoutingKey()
            )
            .retryDelay(retryDelay)
            .maxAttempts(maxAttempts)
            .build();
        return RabbitMqSettings.builder(
                RabbitMqConnectionSettings.fromUri(System.getenv("KOBOL_RABBITMQ_URL")),
                bounded
            )
            .prefetch(2)
            .concurrency(2)
            .confirmTimeout(Duration.ofSeconds(5L))
            .shutdownTimeout(Duration.ofSeconds(10L))
            .build();
    }

    private static void delete(RabbitMqSettings settings, RabbitMqTopology topology) {
        try (Connection connection = settings.getConnection().factory().newConnection();
             Channel channel = connection.createChannel()) {
            channel.queueDelete(topology.getQueue());
            channel.queueDelete(topology.getRetryQueue());
            channel.queueDelete(topology.getDeadLetterQueue());
            channel.exchangeDelete(topology.getExchange());
            channel.exchangeDelete(topology.getDeadLetterExchange());
        } catch (Exception ignored) {
            // Cleanup is best effort; CI brokers are disposable.
        }
    }
}
