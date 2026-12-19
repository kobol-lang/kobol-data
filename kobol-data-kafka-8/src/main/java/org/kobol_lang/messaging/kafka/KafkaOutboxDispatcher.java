package org.kobol_lang.messaging.kafka;

import org.kobol_lang.data.OutboxDispatcher;
import org.kobol_lang.data.OutboxMessage;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessagePublisher;

import java.util.Objects;

/** Bridges the transactional outbox to a Kafka publisher. */
public final class KafkaOutboxDispatcher implements OutboxDispatcher {
    private final MessagePublisher publisher;

    public KafkaOutboxDispatcher(MessagePublisher publisher) {
        this.publisher = Objects.requireNonNull(publisher, "Publisher is required");
    }

    @Override
    public void dispatch(OutboxMessage message) {
        publisher.publish(MessageEnvelope.from(message));
    }
}
