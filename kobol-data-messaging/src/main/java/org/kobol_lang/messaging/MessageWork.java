package org.kobol_lang.messaging;

import org.kobol_lang.data.UnitOfWork;

/**
 * Business work for one message, running inside the consumer transaction.
 *
 * <p>The unit of work is the same transaction that records the inbox row. Work
 * written through it commits and rolls back with the inbox entry, so the
 * consumer can acknowledge only after one durable commit.
 */
@FunctionalInterface
public interface MessageWork {

    Acknowledgement handle(MessageEnvelope message, UnitOfWork unitOfWork) throws Exception;
}
