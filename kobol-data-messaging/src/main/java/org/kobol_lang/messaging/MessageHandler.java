package org.kobol_lang.messaging;

/**
 * Consumer callback for one delivered envelope.
 *
 * <p>The handler returns an explicit {@link Acknowledgement}. Returning
 * {@code ACK} promises that the business work is durable. A handler must not
 * acknowledge a message before its transaction commits.
 */
public interface MessageHandler {

    Acknowledgement handle(MessageEnvelope message);
}
