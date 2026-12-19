package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.TransactionException;

import java.sql.SQLException;
import java.sql.SQLNonTransientException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;

/** Maps JDBC failures to stable Kobol error categories. */
final class JdbcErrors {
    private JdbcErrors() {
    }

    static TransactionException transaction(String operation, SQLException cause) {
        ErrorCategory category = classify(cause);
        return new TransactionException(
            "Transaction " + operation + " failed",
            operation,
            "jdbc",
            category,
            remediation(category),
            cause
        );
    }

    static DataAccessException dataAccess(String operation, SQLException cause) {
        ErrorCategory category = classify(cause);
        return new DataAccessException(
            "JDBC " + operation + " failed",
            operation,
            "jdbc",
            category,
            remediation(category),
            cause
        );
    }

    static DataAccessException unsupported(String operation, String message) {
        return new DataAccessException(
            message,
            operation,
            "jdbc",
            ErrorCategory.TERMINAL,
            "Correct the request before retrying.",
            null
        );
    }

    static ErrorCategory classify(SQLException cause) {
        String state = cause.getSQLState();
        if (state != null) {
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
        }
        if (cause instanceof SQLTransientException || cause instanceof SQLTimeoutException) {
            return ErrorCategory.RETRYABLE;
        }
        if (cause instanceof SQLNonTransientException) {
            return ErrorCategory.TERMINAL;
        }
        return ErrorCategory.TERMINAL;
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
