package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.TransactionSavepoint;
import org.kobol_lang.data.UnitOfWork;
import jakarta.persistence.EntityManager;
import org.hibernate.Transaction;

/**
 * Explicit unit of work backed by one Hibernate entity manager.
 *
 * <p>The handle never stores state in a thread-local and never exposes the
 * entity manager through the Kobol contract. Savepoints are deliberately
 * unsupported; workloads that need them must use the JDBC adapter.
 */
final class HibernateUnitOfWork implements UnitOfWork {
    private final EntityManager entityManager;
    private final Transaction transaction;
    private final boolean readOnly;
    private boolean completed;

    HibernateUnitOfWork(EntityManager entityManager, Transaction transaction, boolean readOnly) {
        this.entityManager = entityManager;
        this.transaction = transaction;
        this.readOnly = readOnly;
    }

    EntityManager entityManager() {
        return entityManager;
    }

    @Override
    public boolean isActive() {
        return !completed && transaction.isActive();
    }

    @Override
    public boolean isReadOnly() {
        return readOnly;
    }

    @Override
    public boolean isRollbackOnly() {
        return isActive() && transaction.getRollbackOnly();
    }

    @Override
    public void markRollbackOnly() {
        requireActive("mark-rollback-only");
        transaction.setRollbackOnly();
    }

    @Override
    public void commit() {
        requireActive("commit");
        if (transaction.getRollbackOnly()) {
            throw new TransactionException(
                "JPA transaction is rollback-only",
                "commit",
                "jpa",
                ErrorCategory.TERMINAL,
                "Remove the rollback-only marker or roll back explicitly.",
                null
            );
        }
        try {
            entityManager.flush();
            transaction.commit();
            completed = true;
        } catch (RuntimeException failure) {
            throw HibernateErrors.transaction("commit", failure);
        }
    }

    @Override
    public void rollback() {
        if (completed) {
            return;
        }
        try {
            if (transaction.isActive()) {
                transaction.rollback();
            }
        } catch (RuntimeException failure) {
            throw HibernateErrors.transaction("rollback", failure);
        } finally {
            completed = true;
        }
    }

    @Override
    public TransactionSavepoint createSavepoint(String name) {
        throw unsupported("create-savepoint");
    }

    @Override
    public void rollbackTo(TransactionSavepoint savepoint) {
        throw unsupported("rollback-to-savepoint");
    }

    @Override
    public void releaseSavepoint(TransactionSavepoint savepoint) {
        throw unsupported("release-savepoint");
    }

    @Override
    public <R> R resource(Class<R> resourceType) {
        throw new TransactionException(
            "JPA adapter resources are internal",
            "resource",
            "jpa",
            ErrorCategory.TERMINAL,
            "Use JpaRepository for aggregate access and the JDBC adapter for low-level access.",
            null
        );
    }

    private void requireActive(String operation) {
        if (!isActive()) {
            throw new TransactionException(
                "JPA transaction is not active",
                operation,
                "jpa",
                ErrorCategory.TERMINAL,
                "Run repository work inside HibernateRuntime.execute.",
                null
            );
        }
    }

    private static TransactionException unsupported(String operation) {
        return new TransactionException(
            "JPA transaction does not support savepoints",
            operation,
            "jpa",
            ErrorCategory.TERMINAL,
            "Use the JDBC adapter for savepoint workflows.",
            null
        );
    }
}
