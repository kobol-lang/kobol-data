package org.kobol_lang.data;

/** Work that runs inside one transaction boundary. */
@FunctionalInterface
public interface TransactionWork<T> {

    /**
     * Executes business work with the active unit of work.
     *
     * <p>Return normally to commit. Throw to roll back. Call
     * {@link UnitOfWork#markRollbackOnly()} to force a rollback while returning
     * normally.
     */
    T execute(UnitOfWork unitOfWork) throws Exception;
}
