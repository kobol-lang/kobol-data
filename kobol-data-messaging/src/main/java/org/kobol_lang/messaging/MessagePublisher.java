package org.kobol_lang.messaging;

/**
 * Transport-neutral publisher.
 *
 * <p>A publish call returns only after the transport accepted the message under
 * its configured durability policy. A failure is a typed {@link MessagingException}.
 */
public interface MessagePublisher {

    void publish(MessageEnvelope message);
}
