package org.kobol_lang.data;

/**
 * Owns begin, commit, rollback, and resource acquisition for one transaction.
 *
 * <p>The runtime is the only transaction owner. Implementations must not keep
 * connection or transaction state in a thread-local or global field.
 */
public interface TransactionRuntime {

    /**
     * Runs {@code work} in one transaction and returns its result.
     *
     * <p>Normal completion commits once. Any exception rolls back. A caller can
     * force rollback with {@link UnitOfWork#markRollbackOnly()} or
     * {@link UnitOfWork#rollback()}. Retries are never implicit.
     */
    <T> T execute(TransactionOptions options, TransactionWork<T> work);
}
