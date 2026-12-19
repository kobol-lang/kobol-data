package org.kobol_lang.messaging;

/**
 * Transport-neutral consumer lifecycle.
 *
 * <p>The consumer owns concurrency, polling, broker acknowledgement,
 * retry/dead-letter policy, and deterministic shutdown. Kobol supplies only
 * the immutable message handler.
 */
public interface MessageConsumer extends AutoCloseable {
    /**
     * Starts consuming with the supplied handler. A second start is idempotent
     * only when it uses the same handler.
     */
    void start(MessageHandler handler);

    boolean isStarted();

    @Override
    void close();
}
