package org.kobol_lang.messaging.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessageHandler;
import org.kobol_lang.messaging.MessageConsumer;
import org.kobol_lang.messaging.MessagingException;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * RabbitMQ consumer with manual acknowledgements, bounded prefetch, bounded
 * concurrency, retry, dead-lettering, and a deterministic shutdown.
 *
 * <p>Each concurrent consumer owns its own channel. That keeps AMQP channel
 * access single-threaded and makes the in-flight limit visible: at most
 * {@code concurrency * prefetch} deliveries can be outstanding.
 */
public final class RabbitMqConsumer implements MessageConsumer {
    private final RabbitMqSettings settings;
    private volatile MessageHandler handler;
    private final ConnectionFactory factory;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closing = new AtomicBoolean();
    private final Object retryLock = new Object();
    private final Object lifecycleLock = new Object();
    private final InFlight inFlight = new InFlight();
    private final List<Channel> channels = new ArrayList<Channel>();
    private final List<String> consumerTags = new ArrayList<String>();

    private Connection connection;
    private Channel retryChannel;

    public RabbitMqConsumer(RabbitMqSettings settings) {
        this(settings, null);
    }

    public RabbitMqConsumer(RabbitMqSettings settings, MessageHandler handler) {
        this(
            settings,
            handler,
            Objects.requireNonNull(settings, "RabbitMQ settings are required").getConnection().factory()
        );
    }

    RabbitMqConsumer(RabbitMqSettings settings, MessageHandler handler, ConnectionFactory factory) {
        this.settings = Objects.requireNonNull(settings, "RabbitMQ settings are required");
        this.handler = handler;
        this.factory = Objects.requireNonNull(factory, "Connection factory is required");
    }

    /** Starts the configured number of consumer channels. Calling it twice has no effect. */
    public void start() {
        synchronized (lifecycleLock) {
            if (handler == null) {
                throw new MessagingException(
                    "Message handler is required",
                    "start",
                    "rabbitmq",
                    ErrorCategory.CONFIGURATION,
                    "Supply a handler before starting the consumer.",
                    null
                );
            }
            if (closing.get()) {
                throw new MessagingException(
                    "Consumer is closed",
                    "start",
                    "rabbitmq",
                    ErrorCategory.TERMINAL,
                    "Create a new consumer before starting.",
                    null
                );
            }
            if (!started.compareAndSet(false, true)) {
                return;
            }
            try {
                connection = factory.newConnection();
                retryChannel = connection.createChannel();
                RabbitMqTopologyDeclarer.declare(retryChannel, settings.getTopology());
                retryChannel.confirmSelect();

                for (int index = 0; index < settings.getConcurrency(); index++) {
                    Channel channel = connection.createChannel();
                    channel.basicQos(settings.getPrefetch());
                    String tag = channel.basicConsume(
                        settings.getTopology().getQueue(),
                        false,
                        new DeliveryConsumer(channel)
                    );
                    channels.add(channel);
                    consumerTags.add(tag);
                }
            } catch (Exception failure) {
                started.set(false);
                closeResources();
                throw RabbitMqErrors.start("RabbitMQ consumer start failed", failure);
            }
        }
    }

    @Override
    public void start(MessageHandler handler) {
        MessageHandler supplied = Objects.requireNonNull(handler, "Message handler is required");
        synchronized (lifecycleLock) {
            if (this.handler != null && this.handler != supplied) {
                throw new MessagingException(
                    "Consumer already has a different handler",
                    "start",
                    "rabbitmq",
                    ErrorCategory.CONFIGURATION,
                    "Start this consumer only with its original handler.",
                    null
                );
            }
            this.handler = supplied;
            start();
        }
    }

    @Override
    public boolean isStarted() {
        return started.get();
    }

    public int getInFlight() {
        return inFlight.count();
    }

    @Override
    public void close() {
        synchronized (lifecycleLock) {
            if (!closing.compareAndSet(false, true)) {
                return;
            }
            inFlight.stopAccepting();
            cancelConsumers();
        }
        inFlight.awaitZero(settings.getShutdownTimeout());
        synchronized (lifecycleLock) {
            closeResources();
            started.set(false);
        }
    }

    private void cancelConsumers() {
        for (int index = 0; index < channels.size(); index++) {
            try {
                channels.get(index).basicCancel(consumerTags.get(index));
            } catch (Exception ignored) {
                // Continue cancelling the remaining consumers.
            }
        }
    }

    private void closeResources() {
        int timeout = (int) settings.getShutdownTimeout().toMillis();
        Channel currentRetryChannel;
        synchronized (retryLock) {
            currentRetryChannel = retryChannel;
            retryChannel = null;
        }
        Connection currentConnection = connection;
        connection = null;
        try {
            if (currentConnection != null) {
                currentConnection.close(200, "Kobol shutdown", timeout);
            }
        } catch (Exception ignored) {
            // The bounded close either completed or the connection is already gone.
        } finally {
            abortChannel(currentRetryChannel);
            for (Channel channel : channels) {
                abortChannel(channel);
            }
            channels.clear();
            consumerTags.clear();
        }
    }

    private static void abortChannel(Channel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.abort();
        } catch (Exception ignored) {
            // Already closed.
        }
    }

    private void consume(Channel channel, Envelope envelope, AMQP.BasicProperties properties, byte[] body) {
        long deliveryTag = envelope.getDeliveryTag();
        if (!inFlight.begin()) {
            safeNack(channel, deliveryTag, true);
            return;
        }
        try {
            MessageEnvelope message = RabbitMqHeaders.from(
                envelope,
                properties,
                body,
                settings.getTopology().getExchange(),
                Instant.now()
            );
            if (message == null) {
                safeNack(channel, deliveryTag, false);
                return;
            }
            Acknowledgement acknowledgement;
            try {
                acknowledgement = handler.handle(message);
            } catch (RuntimeException failure) {
                acknowledgement = classify(failure);
            }
            apply(channel, deliveryTag, message, properties, body, acknowledgement);
        } catch (Exception failure) {
            safeNack(channel, deliveryTag, true);
        } finally {
            inFlight.end();
        }
    }

    private void apply(
        Channel channel,
        long deliveryTag,
        MessageEnvelope message,
        AMQP.BasicProperties properties,
        byte[] body,
        Acknowledgement acknowledgement
    ) throws IOException {
        switch (acknowledgement) {
            case ACK:
                channel.basicAck(deliveryTag, false);
                return;
            case REJECT:
                channel.basicNack(deliveryTag, false, false);
                return;
            case RETRY:
                int attempts = RabbitMqHeaders.attempts(properties);
                if (attempts >= settings.getTopology().getMaxAttempts()) {
                    channel.basicNack(deliveryTag, false, false);
                    return;
                }
                republishRetry(message, attempts + 1);
                channel.basicAck(deliveryTag, false);
                return;
            default:
                throw new IllegalStateException("Unsupported acknowledgement: " + acknowledgement);
        }
    }

    private void republishRetry(MessageEnvelope message, int attempts) throws IOException {
        synchronized (retryLock) {
            if (retryChannel == null || !retryChannel.isOpen()) {
                throw new IOException("Retry channel is closed");
            }
            retryChannel.basicPublish(
                "",
                settings.getTopology().getRetryQueue(),
                RabbitMqHeaders.toProperties(message, attempts),
                message.getPayload()
            );
            try {
                retryChannel.waitForConfirmsOrDie(settings.getConfirmTimeout().toMillis());
            } catch (Exception failure) {
                throw new IOException("Retry publish was not confirmed", failure);
            }
        }
    }

    private static void safeNack(Channel channel, long deliveryTag, boolean requeue) {
        try {
            channel.basicNack(deliveryTag, false, requeue);
        } catch (Exception ignored) {
            // A closed channel makes the broker redeliver the message.
        }
    }

    private static Acknowledgement classify(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof KobolDataException) {
                ErrorCategory category = ((KobolDataException) current).getCategory();
                if (category == ErrorCategory.TERMINAL || category == ErrorCategory.CONFIGURATION) {
                    return Acknowledgement.REJECT;
                }
                return Acknowledgement.RETRY;
            }
            current = current.getCause();
        }
        return Acknowledgement.RETRY;
    }

    private final class DeliveryConsumer extends DefaultConsumer {
        private DeliveryConsumer(Channel channel) {
            super(channel);
        }

        @Override
        public void handleDelivery(
            String consumerTag,
            Envelope envelope,
            AMQP.BasicProperties properties,
            byte[] body
        ) throws IOException {
            consume(getChannel(), envelope, properties, body);
        }
    }

    /** Bounded in-flight delivery counter used by the shutdown drain. */
    private static final class InFlight {
        private final Object monitor = new Object();
        private int count;
        private boolean accepting = true;

        private boolean begin() {
            synchronized (monitor) {
                if (!accepting) {
                    return false;
                }
                count++;
                return true;
            }
        }

        private void end() {
            synchronized (monitor) {
                count--;
                if (count == 0) {
                    monitor.notifyAll();
                }
            }
        }

        private void stopAccepting() {
            synchronized (monitor) {
                accepting = false;
            }
        }

        private int count() {
            synchronized (monitor) {
                return count;
            }
        }

        private boolean awaitZero(Duration timeout) {
            long deadline = System.nanoTime() + timeout.toNanos();
            synchronized (monitor) {
                while (count > 0) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0L) {
                        return false;
                    }
                    try {
                        monitor.wait(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
                return true;
            }
        }
    }
}
