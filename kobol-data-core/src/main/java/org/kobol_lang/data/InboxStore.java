package org.kobol_lang.data;

/**
 * Vendor-neutral inbox port for consumer idempotency.
 *
 * <p>{@link #apply(UnitOfWork, InboxMessage, InboxWork)} stores the message id
 * and runs the business work in the same transaction. A duplicate id returns
 * {@code false} without running the work again.
 */
public interface InboxStore {

    /**
     * Applies one message exactly once.
     *
     * @return {@code true} when the work ran; {@code false} for a duplicate id
     */
    boolean apply(UnitOfWork unitOfWork, InboxMessage message, InboxWork work) throws Exception;
}
