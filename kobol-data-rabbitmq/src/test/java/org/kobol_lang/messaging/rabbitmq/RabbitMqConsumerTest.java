package org.kobol_lang.messaging.rabbitmq;

import com.github.fridujo.rabbitmq.mock.MockConnectionFactory;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessagingException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RabbitMqConsumerTest {

    @Test
    void startsThroughVendorNeutralHandlerPort() {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqSettings settings = RabbitMqTestSupport.settings(
            RabbitMqTestSupport.topology(Duration.ofSeconds(30L), 3)
        );
        try (RabbitMqConsumer consumer = new RabbitMqConsumer(settings, null, factory)) {
            consumer.start(message -> Acknowledgement.ACK);
            assertTrue(consumer.isStarted());
        }
    }

    @Test
    void acknowledgesAcceptedMessage() throws Exception {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqSettings settings = RabbitMqTestSupport.settings(
            RabbitMqTestSupport.topology(Duration.ofSeconds(30L), 3)
        );
        CountDownLatch processed = new CountDownLatch(1);

        try (RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
             RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, message -> {
                 assertEquals("m-1", message.getId());
                 assertEquals(RabbitMqTestSupport.EXCHANGE, message.getDestination());
                 assertEquals(RabbitMqTestSupport.ROUTING_KEY, message.getRoutingKey());
                 assertEquals("application/json", message.getContentType());
                 assertEquals("corr-m-1", message.getCorrelationId());
                 assertEquals("cause-m-1", message.getCausationId());
                 assertEquals("acme", message.getHeaders().get("tenant"));
                 processed.countDown();
                 return Acknowledgement.ACK;
             })) {
            consumer.start();
            publisher.publish(RabbitMqTestSupport.envelope("m-1"));

            assertTrue(processed.await(3L, TimeUnit.SECONDS));
            RabbitMqTestSupport.await(
                () -> RabbitMqTestSupport.messageCount(factory, RabbitMqTestSupport.QUEUE) == 0L,
                "Accepted message must be removed from the main queue"
            );
        }
    }

    @Test
    void retryMovesMessageToRetryQueueWithAttemptHeader() throws Exception {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqSettings settings = RabbitMqTestSupport.settings(
            RabbitMqTestSupport.topology(Duration.ofSeconds(60L), 3)
        );
        CountDownLatch processed = new CountDownLatch(1);

        try (RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
             RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, message -> {
                 processed.countDown();
                 return Acknowledgement.RETRY;
             })) {
            consumer.start();
            publisher.publish(RabbitMqTestSupport.envelope("m-2"));

            assertTrue(processed.await(3L, TimeUnit.SECONDS));
            RabbitMqTestSupport.await(
                () -> RabbitMqTestSupport.messageCount(factory, RabbitMqTestSupport.QUEUE) == 0L
                    && RabbitMqTestSupport.messageCount(factory, settings.getTopology().getRetryQueue()) == 1L,
                "Retryable message must move to the retry queue"
            );

            try (Connection connection = factory.newConnection();
                 Channel channel = connection.createChannel()) {
                GetResponse response = channel.basicGet(settings.getTopology().getRetryQueue(), true);
                assertNotNull(response);
                assertEquals("1", response.getProps().getHeaders().get("kobol-attempts"));
            }
        }
    }

    @Test
    void deadLettersAfterMaxAttempts() throws Exception {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqTopology topology = RabbitMqTestSupport.topology(Duration.ofSeconds(60L), 1);
        RabbitMqSettings settings = RabbitMqTestSupport.settings(topology);
        CountDownLatch processed = new CountDownLatch(1);

        try (RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, message -> {
            processed.countDown();
            return Acknowledgement.RETRY;
        })) {
            consumer.start();
            publishWithAttempts(factory, topology, RabbitMqTestSupport.envelope("m-3"), 1);

            assertTrue(processed.await(3L, TimeUnit.SECONDS));
            RabbitMqTestSupport.await(
                () -> RabbitMqTestSupport.messageCount(factory, topology.getDeadLetterQueue()) == 1L,
                "Message at the attempt limit must be dead-lettered"
            );
            assertEquals(0L, RabbitMqTestSupport.messageCount(factory, topology.getRetryQueue()));
        }
    }

    @Test
    void rejectsTerminalFailureStraightToDeadLetterQueue() throws Exception {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqTopology topology = RabbitMqTestSupport.topology(Duration.ofSeconds(60L), 5);
        RabbitMqSettings settings = RabbitMqTestSupport.settings(topology);
        CountDownLatch processed = new CountDownLatch(1);

        try (RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
             RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, message -> {
                 processed.countDown();
                 throw new MessagingException(
                     "Unprocessable message",
                     "consume",
                     "orders",
                     ErrorCategory.TERMINAL,
                     "Inspect the payload.",
                     null
                 );
             })) {
            consumer.start();
            publisher.publish(RabbitMqTestSupport.envelope("m-4"));

            assertTrue(processed.await(3L, TimeUnit.SECONDS));
            RabbitMqTestSupport.await(
                () -> RabbitMqTestSupport.messageCount(factory, topology.getDeadLetterQueue()) == 1L,
                "Terminal failure must be dead-lettered"
            );
            assertEquals(0L, RabbitMqTestSupport.messageCount(factory, topology.getRetryQueue()));
        }
    }

    @Test
    void retriesRetryableFailure() throws Exception {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqTopology topology = RabbitMqTestSupport.topology(Duration.ofSeconds(60L), 5);
        RabbitMqSettings settings = RabbitMqTestSupport.settings(topology);
        CountDownLatch processed = new CountDownLatch(1);

        try (RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
             RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, message -> {
                 processed.countDown();
                 throw new MessagingException(
                     "Dependency unavailable",
                     "consume",
                     "orders",
                     ErrorCategory.RETRYABLE,
                     "Retry later.",
                     null
                 );
             })) {
            consumer.start();
            publisher.publish(RabbitMqTestSupport.envelope("m-5"));

            assertTrue(processed.await(3L, TimeUnit.SECONDS));
            RabbitMqTestSupport.await(
                () -> RabbitMqTestSupport.messageCount(factory, topology.getRetryQueue()) == 1L,
                "Retryable failure must use the retry queue"
            );
            assertEquals(0L, RabbitMqTestSupport.messageCount(factory, topology.getDeadLetterQueue()));
        }
    }

    @Test
    void malformedMessageGoesToDeadLetterQueueWithoutCallingHandler() throws Exception {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqTopology topology = RabbitMqTestSupport.topology(Duration.ofSeconds(60L), 5);
        RabbitMqSettings settings = RabbitMqTestSupport.settings(topology);
        AtomicBoolean handled = new AtomicBoolean();

        try (RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, message -> {
            handled.set(true);
            return Acknowledgement.ACK;
        })) {
            consumer.start();
            try (Connection connection = factory.newConnection();
                 Channel channel = connection.createChannel()) {
                RabbitMqTopologyDeclarer.declare(channel, topology);
                channel.basicPublish(
                    RabbitMqTestSupport.EXCHANGE,
                    RabbitMqTestSupport.ROUTING_KEY,
                    true,
                    new AMQP.BasicProperties.Builder().build(),
                    new byte[] {1}
                );
            }

            RabbitMqTestSupport.await(
                () -> RabbitMqTestSupport.messageCount(factory, topology.getDeadLetterQueue()) == 1L,
                "Message without an id must be dead-lettered"
            );
            assertFalse(handled.get());
        }
    }

    @Test
    void shutdownWaitsForInFlightWorkThenStops() throws Exception {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqTopology topology = RabbitMqTestSupport.topology(Duration.ofSeconds(60L), 5);
        RabbitMqSettings settings = RabbitMqTestSupport.settings(topology);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);

        RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, message -> {
            entered.countDown();
            try {
                release.await(3L, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            completed.countDown();
            return Acknowledgement.ACK;
        });

        RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
        try {
            consumer.start();
            publisher.publish(RabbitMqTestSupport.envelope("m-6"));
            assertTrue(entered.await(3L, TimeUnit.SECONDS));

            AtomicReference<Throwable> closeFailure = new AtomicReference<Throwable>();
            Thread closer = new Thread(() -> {
                try {
                    consumer.close();
                } catch (Throwable failure) {
                    closeFailure.set(failure);
                }
            });
            closer.start();
            Thread.sleep(100L);
            assertTrue(closer.isAlive(), "Close must wait for the in-flight handler");

            release.countDown();
            closer.join(3000L);

            assertFalse(closer.isAlive(), "Close must finish after in-flight work drains");
            assertNull(closeFailure.get());
            assertEquals(0, consumer.getInFlight());
            assertFalse(consumer.isStarted());
            assertTrue(completed.await(1L, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            consumer.close();
            publisher.close();
        }
    }

    @Test
    void startsOneConsumerPerConfiguredChannelAndRemovesThemOnClose() throws Exception {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqTopology topology = RabbitMqTestSupport.topology(Duration.ofSeconds(30L), 3);
        RabbitMqSettings settings = RabbitMqSettings.builder(
                RabbitMqConnectionSettings.builder().build(),
                topology
            )
            .prefetch(2)
            .concurrency(3)
            .confirmTimeout(Duration.ofSeconds(2L))
            .shutdownTimeout(Duration.ofSeconds(2L))
            .build();
        RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(
            settings,
            factory,
            message -> Acknowledgement.ACK
        );

        consumer.start();
        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {
            assertEquals(3L, channel.consumerCount(RabbitMqTestSupport.QUEUE));
        }

        consumer.close();
        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {
            assertEquals(0L, channel.consumerCount(RabbitMqTestSupport.QUEUE));
        }
    }

    @Test
    void startAfterCloseIsRejected() {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqSettings settings = RabbitMqTestSupport.settings(
            RabbitMqTestSupport.topology(Duration.ofSeconds(30L), 3)
        );
        RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, message -> Acknowledgement.ACK);
        consumer.close();

        MessagingException failure = assertThrows(MessagingException.class, consumer::start);
        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
    }

    private static void publishWithAttempts(
        MockConnectionFactory factory,
        RabbitMqTopology topology,
        MessageEnvelope message,
        int attempts
    ) {
        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {
            RabbitMqTopologyDeclarer.declare(channel, topology);
            channel.basicPublish(
                message.getDestination(),
                message.getRoutingKey(),
                true,
                RabbitMqHeaders.toProperties(message, attempts),
                message.getPayload()
            );
        } catch (Exception failure) {
            throw new IllegalStateException("Raw publish failed", failure);
        }
    }
}
