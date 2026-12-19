package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.DataSourceProvider;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.IsolationLevel;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionRuntime;
import org.kobol_lang.data.TransactionWork;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/**
 * One explicit JDBC transaction owner.
 *
 * <p>Each call acquires a fresh connection, disables auto-commit, applies the
 * requested isolation, read-only, and timeout settings, then commits or rolls
 * back exactly once. No connection or transaction state is stored in a
 * thread-local.
 */
public final class JdbcTransactionManager implements TransactionRuntime {
    private final DataSource dataSource;

    public JdbcTransactionManager(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "Data source is required");
    }

    public JdbcTransactionManager(DataSourceProvider provider) {
        this(Objects.requireNonNull(provider, "Data source provider is required").dataSource());
    }

    @Override
    public <T> T execute(TransactionOptions options, TransactionWork<T> work) {
        Objects.requireNonNull(options, "Transaction options are required");
        Objects.requireNonNull(work, "Transaction work is required");

        Connection connection = acquire();
        try {
            configure(connection, options);
            return run(new JdbcUnitOfWork(connection, options), work);
        } finally {
            closeQuietly(connection);
        }
    }

    private static <T> T run(JdbcUnitOfWork unitOfWork, TransactionWork<T> work) {
        T result;
        try {
            result = work.execute(unitOfWork);
        } catch (Exception failure) {
            rollbackAfterFailure(unitOfWork, failure);
            throw propagate(failure);
        } catch (Error failure) {
            silentRollback(unitOfWork);
            throw failure;
        }

        try {
            if (unitOfWork.isRollbackOnly()) {
                unitOfWork.rollback();
            } else if (!unitOfWork.isCompleted()) {
                unitOfWork.commit();
            }
        } catch (RuntimeException failure) {
            silentRollback(unitOfWork);
            throw failure;
        }
        return result;
    }

    private Connection acquire() {
        try {
            return dataSource.getConnection();
        } catch (SQLException failure) {
            throw JdbcErrors.transaction("acquire", failure);
        }
    }

    private static void configure(Connection connection, TransactionOptions options) {
        try {
            if (connection.getAutoCommit()) {
                connection.setAutoCommit(false);
            }
            IsolationLevel isolation = options.getIsolation();
            if (isolation != IsolationLevel.DEFAULT) {
                int target = sqlIsolation(isolation);
                if (connection.getTransactionIsolation() != target) {
                    connection.setTransactionIsolation(target);
                }
            }
            if (connection.isReadOnly() != options.isReadOnly()) {
                connection.setReadOnly(options.isReadOnly());
            }
        } catch (SQLException failure) {
            throw JdbcErrors.transaction("configure", failure);
        }
    }

    private static int sqlIsolation(IsolationLevel isolation) {
        switch (isolation) {
            case READ_UNCOMMITTED:
                return Connection.TRANSACTION_READ_UNCOMMITTED;
            case READ_COMMITTED:
                return Connection.TRANSACTION_READ_COMMITTED;
            case REPEATABLE_READ:
                return Connection.TRANSACTION_REPEATABLE_READ;
            case SERIALIZABLE:
                return Connection.TRANSACTION_SERIALIZABLE;
            default:
                return Connection.TRANSACTION_NONE;
        }
    }

    private static void rollbackAfterFailure(JdbcUnitOfWork unitOfWork, Exception failure) {
        try {
            unitOfWork.rollback();
        } catch (RuntimeException rollbackFailure) {
            failure.addSuppressed(rollbackFailure);
        }
    }

    private static void silentRollback(JdbcUnitOfWork unitOfWork) {
        try {
            unitOfWork.rollback();
        } catch (RuntimeException ignored) {
            // The original failure is the one worth reporting.
        }
    }

    private static RuntimeException propagate(Exception failure) {
        if (failure instanceof RuntimeException) {
            return (RuntimeException) failure;
        }
        return new TransactionException(
            "Transaction work failed",
            "work",
            "jdbc",
            ErrorCategory.TERMINAL,
            "Correct the failing operation before retrying.",
            failure
        );
    }

    private static void closeQuietly(Connection connection) {
        try {
            connection.close();
        } catch (SQLException ignored) {
            // Closing is best effort. A pool returns or discards the connection.
        }
    }
}
