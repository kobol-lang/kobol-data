package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionSavepoint;
import org.kobol_lang.data.UnitOfWork;
import org.kobol_lang.data.ErrorCategory;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * JDBC unit of work. Owned by {@link JdbcTransactionManager} and valid only for
 * one transaction execution.
 */
final class JdbcUnitOfWork implements UnitOfWork {
    private static final String RESOURCE = "jdbc";

    private final Connection connection;
    private final boolean readOnly;
    private final long startNanos;
    private final long timeoutNanos;
    private final Map<String, Savepoint> savepoints = new LinkedHashMap<String, Savepoint>();

    private boolean active = true;
    private boolean completed;
    private boolean rollbackOnly;
    private int savepointCounter;

    JdbcUnitOfWork(Connection connection, TransactionOptions options) {
        this.connection = connection;
        this.readOnly = options.isReadOnly();
        this.startNanos = System.nanoTime();
        this.timeoutNanos = timeoutNanos(options.getTimeout());
    }

    @Override
    public boolean isActive() {
        return active;
    }

    @Override
    public boolean isReadOnly() {
        return readOnly;
    }

    @Override
    public boolean isRollbackOnly() {
        return rollbackOnly;
    }

    @Override
    public void markRollbackOnly() {
        requireActive("mark-rollback-only");
        rollbackOnly = true;
    }

    @Override
    public void commit() {
        requireActive("commit");
        if (rollbackOnly) {
            throw new TransactionException(
                "Transaction is marked rollback-only",
                "commit",
                RESOURCE,
                ErrorCategory.TERMINAL,
                "Let the transaction roll back instead of committing.",
                null
            );
        }
        if (isExpired()) {
            throw new TransactionException(
                "Transaction exceeded its timeout",
                "commit",
                RESOURCE,
                ErrorCategory.RETRYABLE,
                "Retry with a larger timeout or a smaller unit of work.",
                null
            );
        }
        try {
            connection.commit();
            completed = true;
            active = false;
        } catch (SQLException failure) {
            throw JdbcErrors.transaction("commit", failure);
        }
    }

    @Override
    public void rollback() {
        if (!active) {
            return;
        }
        try {
            connection.rollback();
            completed = true;
            active = false;
        } catch (SQLException failure) {
            throw JdbcErrors.transaction("rollback", failure);
        }
    }

    @Override
    public TransactionSavepoint createSavepoint(String name) {
        requireActive("create-savepoint");
        String actualName = name == null || name.trim().isEmpty()
            ? "kobol_savepoint_" + (++savepointCounter)
            : name;
        if (savepoints.containsKey(actualName)) {
            throw new TransactionException(
                "Savepoint already exists: " + actualName,
                "create-savepoint",
                RESOURCE,
                ErrorCategory.TERMINAL,
                "Use a unique savepoint name.",
                null
            );
        }
        try {
            // The name is a Kobol-owned handle. The driver gets an unnamed
            // savepoint so caller text never becomes a database identifier.
            Savepoint savepoint = connection.setSavepoint();
            savepoints.put(actualName, savepoint);
            return new JdbcSavepoint(actualName);
        } catch (SQLException failure) {
            throw JdbcErrors.transaction("create-savepoint", failure);
        }
    }

    @Override
    public void rollbackTo(TransactionSavepoint savepoint) {
        requireActive("rollback-to-savepoint");
        String name = requireSavepoint(savepoint, "rollback-to-savepoint");
        try {
            connection.rollback(savepoints.get(name));
            discardAfter(name);
        } catch (SQLException failure) {
            throw JdbcErrors.transaction("rollback-to-savepoint", failure);
        }
    }

    @Override
    public void releaseSavepoint(TransactionSavepoint savepoint) {
        requireActive("release-savepoint");
        String name = requireSavepoint(savepoint, "release-savepoint");
        try {
            connection.releaseSavepoint(savepoints.get(name));
        } catch (java.sql.SQLFeatureNotSupportedException unsupported) {
            // Some drivers do not release explicitly. The savepoint still dies at commit.
        } catch (SQLException failure) {
            throw JdbcErrors.transaction("release-savepoint", failure);
        }
        savepoints.remove(name);
    }

    @Override
    public <R> R resource(Class<R> resourceType) {
        requireActive("resource");
        if (resourceType == Connection.class) {
            return resourceType.cast(connection);
        }
        throw new ConfigurationException(
            "Unsupported transaction resource: " + resourceType.getName(),
            "resource",
            "Use Connection.class with the JDBC adapter.",
            null
        );
    }

    Connection connection() {
        return connection;
    }

    boolean isCompleted() {
        return completed;
    }

    int queryTimeoutSeconds() {
        if (timeoutNanos == 0L) {
            return 0;
        }
        long remaining = timeoutNanos - elapsedNanos();
        if (remaining <= 0L) {
            return 1;
        }
        long seconds = remaining / 1_000_000_000L;
        if (remaining % 1_000_000_000L != 0L) {
            seconds++;
        }
        return seconds > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) seconds;
    }

    void checkTimeout(String operation) {
        if (isExpired()) {
            throw new TransactionException(
                "Transaction exceeded its timeout",
                operation,
                RESOURCE,
                ErrorCategory.RETRYABLE,
                "Retry with a larger timeout or a smaller unit of work.",
                null
            );
        }
    }

    private boolean isExpired() {
        return timeoutNanos != 0L && elapsedNanos() > timeoutNanos;
    }

    private long elapsedNanos() {
        return System.nanoTime() - startNanos;
    }

    private static long timeoutNanos(Duration timeout) {
        if (timeout.isZero()) {
            return 0L;
        }
        try {
            return timeout.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    private String requireSavepoint(TransactionSavepoint savepoint, String operation) {
        if (!(savepoint instanceof JdbcSavepoint)) {
            throw new TransactionException(
                "Savepoint was not created by this transaction",
                operation,
                RESOURCE,
                ErrorCategory.TERMINAL,
                "Use the savepoint returned by createSavepoint.",
                null
            );
        }
        String name = savepoint.name();
        if (!savepoints.containsKey(name)) {
            throw new TransactionException(
                "Savepoint is no longer active: " + name,
                operation,
                RESOURCE,
                ErrorCategory.TERMINAL,
                "Create a new savepoint before using it.",
                null
            );
        }
        return name;
    }

    private void discardAfter(String name) {
        boolean reached = false;
        Iterator<Map.Entry<String, Savepoint>> iterator = savepoints.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<String, Savepoint> entry = iterator.next();
            if (reached) {
                iterator.remove();
            } else if (entry.getKey().equals(name)) {
                reached = true;
            }
        }
    }

    private void requireActive(String operation) {
        if (!active) {
            throw new TransactionException(
                "Transaction is not active",
                operation,
                RESOURCE,
                ErrorCategory.TERMINAL,
                "Run data access inside TransactionRuntime.execute.",
                null
            );
        }
    }

    private static final class JdbcSavepoint implements TransactionSavepoint {
        private final String name;

        private JdbcSavepoint(String name) {
            this.name = name;
        }

        @Override
        public String name() {
            return name;
        }
    }
}
