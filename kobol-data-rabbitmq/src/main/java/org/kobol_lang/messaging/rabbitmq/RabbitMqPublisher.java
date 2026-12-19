package org.kobol_lang.messaging.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessagePublisher;
import org.kobol_lang.messaging.MessagingException;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * RabbitMQ publisher with publisher confirms.
 *
 * <p>One confirmed channel is guarded by a lock because AMQP channels are not
 * thread-safe. {@link #publish(MessageEnvelope)} returns only after the broker
 * confirms the message and no unroutable return was reported.
 */
public final class RabbitMqPublisher implements MessagePublisher, AutoCloseable {
    private final RabbitMqSettings settings;
    private final ConnectionFactory factory;
    private final Object lock = new Object();
    private final AtomicReference<String> returned = new AtomicReference<String>();

    private Connection connection;
    private Channel channel;
    private volatile boolean closed;

    public RabbitMqPublisher(RabbitMqSettings settings) {
        this(settings, Objects.requireNonNull(settings, "RabbitMQ settings are required").getConnection().factory());
    }

    RabbitMqPublisher(RabbitMqSettings settings, ConnectionFactory factory) {
        this.settings = Objects.requireNonNull(settings, "RabbitMQ settings are required");
        this.factory = Objects.requireNonNull(factory, "Connection factory is required");
    }

    @Override
    public void publish(MessageEnvelope message) {
        Objects.requireNonNull(message, "Message is required");
        if (closed) {
            throw new MessagingException(
                "Publisher is closed",
                "publish",
                "rabbitmq",
                ErrorCategory.TERMINAL,
                "Create a new publisher before publishing.",
                null
            );
        }
        synchronized (lock) {
            if (closed) {
                throw new MessagingException(
                    "Publisher is closed",
                    "publish",
                    "rabbitmq",
                    ErrorCategory.TERMINAL,
                    "Create a new publisher before publishing.",
                    null
                );
            }
            ensureOpen();
            returned.set(null);
            try {
                AMQP.BasicProperties properties = RabbitMqHeaders.toProperties(message);
                String routingKey = message.getRoutingKey() == null ? "" : message.getRoutingKey();
                channel.basicPublish(
                    message.getDestination(),
                    routingKey,
                    true,
                    properties,
                    message.getPayload()
                );
                channel.waitForConfirmsOrDie(settings.getConfirmTimeout().toMillis());
                String returnedMessage = returned.get();
                if (returnedMessage != null) {
                    throw new MessagingException(
                        "RabbitMQ returned an unroutable message: " + returnedMessage,
                        "publish",
                        "rabbitmq",
                        ErrorCategory.TERMINAL,
                        "Declare and bind the destination exchange and queue before publishing.",
                        null
                    );
                }
            } catch (MessagingException failure) {
                throw failure;
            } catch (Exception failure) {
                throw RabbitMqErrors.publish("publish", failure);
            }
        }
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            closeResources();
        }
    }

    private void ensureOpen() {
        if (channel != null && channel.isOpen()) {
            return;
        }
        closeResources();
        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
            RabbitMqTopologyDeclarer.declare(channel, settings.getTopology());
            channel.addReturnListener((replyCode, replyText, exchange, routingKey, properties, body) ->
                returned.set(exchange + "/" + routingKey + ": " + replyText)
            );
            channel.confirmSelect();
        } catch (Exception failure) {
            closeResources();
            throw RabbitMqErrors.publish("start", failure);
        }
    }

    private void closeResources() {
        int timeout = (int) settings.getShutdownTimeout().toMillis();
        Connection currentConnection = connection;
        Channel currentChannel = channel;
        connection = null;
        channel = null;
        try {
            if (currentConnection != null) {
                currentConnection.close(200, "Kobol shutdown", timeout);
            }
        } catch (Exception ignored) {
            // The bounded close either completed or the connection is already gone.
        } finally {
            abortQuietly(currentChannel);
        }
    }

    private static void abortQuietly(Channel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.abort();
        } catch (Exception ignored) {
            // Already closed.
        }
    }
}
