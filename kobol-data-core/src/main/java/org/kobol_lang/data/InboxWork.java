package org.kobol_lang.data;

/** Business work that runs once for an inbox message. */
@FunctionalInterface
public interface InboxWork {

    /**
     * Executes the business work with the active unit of work.
     *
     * <p>The inbox row and this work commit or roll back together. Throw to
     * make the message eligible for redelivery.
     */
    void execute(UnitOfWork unitOfWork) throws Exception;
}
