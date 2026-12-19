package org.kobol_lang.data;

/**
 * Explicit handle for one active transaction.
 *
 * <p>The handle is valid only inside {@link TransactionWork#execute(UnitOfWork)}.
 * It never escapes the transaction owner and it never stores state in a
 * thread-local.
 */
public interface UnitOfWork {

    boolean isActive();

    boolean isReadOnly();

    /** Returns {@code true} when the transaction must roll back at completion. */
    boolean isRollbackOnly();

    /** Forces rollback at completion without throwing an exception. */
    void markRollbackOnly();

    /** Commits once. Fails when the unit of work is inactive or rollback-only. */
    void commit();

    /** Rolls back once. Safe to call after an earlier rollback. */
    void rollback();

    /** Creates a savepoint. A {@code null} name lets the adapter generate one. */
    TransactionSavepoint createSavepoint(String name);

    /** Rolls back to the savepoint and discards every later savepoint. */
    void rollbackTo(TransactionSavepoint savepoint);

    /** Releases the savepoint without changing data. */
    void releaseSavepoint(TransactionSavepoint savepoint);

    /**
     * Returns a typed resource owned by this transaction.
     *
     * <p>The JDBC adapter exposes {@code java.sql.Connection}. Other adapters
     * expose their own resource type without leaking it into core contracts.
     */
    <R> R resource(Class<R> resourceType);
}
