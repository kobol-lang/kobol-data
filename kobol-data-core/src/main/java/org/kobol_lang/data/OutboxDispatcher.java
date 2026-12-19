package org.kobol_lang.data;

/**
 * Delivers one leased outbox message to a broker or another transport.
 *
 * <p>The relay calls this outside a database transaction so a slow broker does
 * not hold a connection open. The message can be delivered more than once after
 * a crash; the consumer inbox makes the business effect idempotent.
 */
@FunctionalInterface
public interface OutboxDispatcher {

    /**
     * Delivers one message.
     *
     * <p>Throw a {@link KobolDataException} to choose an explicit error
     * category. Any other exception is treated as retryable.
     */
    void dispatch(OutboxMessage message) throws Exception;
}
