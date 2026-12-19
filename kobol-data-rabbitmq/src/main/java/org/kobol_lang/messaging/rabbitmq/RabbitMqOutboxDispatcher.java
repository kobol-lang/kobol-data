package org.kobol_lang.messaging.rabbitmq;

import org.kobol_lang.data.OutboxDispatcher;
import org.kobol_lang.data.OutboxMessage;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessagePublisher;

import java.util.Objects;

/** Bridges the transactional outbox to a RabbitMQ publisher. */
public final class RabbitMqOutboxDispatcher implements OutboxDispatcher {
    private final MessagePublisher publisher;

    public RabbitMqOutboxDispatcher(MessagePublisher publisher) {
        this.publisher = Objects.requireNonNull(publisher, "Publisher is required");
    }

    @Override
    public void dispatch(OutboxMessage message) {
        publisher.publish(MessageEnvelope.from(message));
    }
}
