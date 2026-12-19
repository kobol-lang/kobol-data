package org.kobol_lang.data.jpa;

import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.data.OptimisticLockException;
import org.kobol_lang.data.TransactionException;

import java.sql.SQLException;
import java.sql.SQLNonTransientException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Maps Jakarta Persistence failures to stable Kobol error categories.
 *
 * <p>No Hibernate type is referenced here. The provider-specific module calls
 * these helpers with the original exception, and the cause chain remains
 * available for diagnosis.
 */
public final class JpaErrors {
    private static final String RESOURCE = "jpa";
    private static final int MAX_CAUSE_DEPTH = 32;

    private JpaErrors() {
    }

    /** Maps a repository operation failure, keeping optimistic races typed. */
    public static KobolDataException repository(String operation, Throwable cause) {
        if (isOptimistic(cause)) {
            return optimisticLock(operation, cause);
        }
        return dataAccess(operation, cause);
    }

    public static DataAccessException dataAccess(String operation, Throwable cause) {
        ErrorCategory category = classify(cause);
        return new DataAccessException(
            "JPA " + operation + " failed",
            operation,
            RESOURCE,
            category,
            remediation(category),
            cause
        );
    }

    public static OptimisticLockException optimisticLock(String operation, Throwable cause) {
        return new OptimisticLockException(
            "JPA " + operation + " lost an optimistic lock",
            operation,
            RESOURCE,
            cause
        );
    }

    /** Maps a transaction lifecycle failure, keeping optimistic races typed. */
    public static KobolDataException transaction(String operation, Throwable cause) {
        if (isOptimistic(cause)) {
            return optimisticLock(operation, cause);
        }
        ErrorCategory category = classify(cause);
        return new TransactionException(
            "JPA transaction " + operation + " failed",
            operation,
            RESOURCE,
            category,
            remediation(category),
            cause
        );
    }

    /** Typed guard for an aggregate that would return an uninitialized association. */
    public static DataAccessException unloaded(
        String operation,
        String entityName,
        String attribute,
        FetchPlan fetchPlan
    ) {
        return new DataAccessException(
            "JPA " + operation + " left attribute '" + attribute + "' of "
                + entityName + " unloaded; fetch plan was " + fetchPlan,
            operation,
            RESOURCE,
            ErrorCategory.TERMINAL,
            "Add the attribute path to the FetchPlan or load the data through JDBC.",
            null
        );
    }

    public static boolean isOptimistic(Throwable cause) {
        return classify(cause) == ErrorCategory.CONCURRENCY;
    }

    public static ErrorCategory classify(Throwable cause) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
        Throwable current = cause;
        int depth = 0;

        while (current != null && depth < MAX_CAUSE_DEPTH && seen.add(current)) {
            if (current instanceof jakarta.persistence.OptimisticLockException
                || current instanceof jakarta.persistence.PessimisticLockException) {
                return ErrorCategory.CONCURRENCY;
            }
            if (current instanceof SQLException) {
                ErrorCategory fromSql = classifySql((SQLException) current);
                if (fromSql != null) {
                    return fromSql;
                }
            }
            current = current.getCause();
            depth++;
        }

        if (cause instanceof SQLTransientException || cause instanceof SQLTimeoutException) {
            return ErrorCategory.RETRYABLE;
        }
        if (cause instanceof SQLNonTransientException) {
            return ErrorCategory.TERMINAL;
        }
        return ErrorCategory.TERMINAL;
    }

    private static ErrorCategory classifySql(SQLException failure) {
        String state = failure.getSQLState();
        if (state == null) {
            return null;
        }
        if (state.startsWith("08")) {
            return ErrorCategory.RETRYABLE;
        }
        if (state.startsWith("40")) {
            if ("40001".equals(state) || "40P01".equals(state)) {
                return ErrorCategory.CONCURRENCY;
            }
            return ErrorCategory.RETRYABLE;
        }
        if (state.startsWith("23") || state.startsWith("42")) {
            return ErrorCategory.TERMINAL;
        }
        if (state.startsWith("53") || state.startsWith("57")) {
            return ErrorCategory.RETRYABLE;
        }
        return null;
    }

    private static String remediation(ErrorCategory category) {
        if (category == ErrorCategory.RETRYABLE) {
            return "Retry the operation with bounded backoff.";
        }
        if (category == ErrorCategory.CONCURRENCY) {
            return "Reload the aggregate and retry with its current version.";
        }
        return "Inspect the cause and correct the request or the data before retrying.";
    }
}
