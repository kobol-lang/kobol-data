package org.kobol_lang.data;

/** Failure from a query, update, batch, or stream operation. */
public class DataAccessException extends KobolDataException {
    private static final long serialVersionUID = 1L;

    public DataAccessException(
        String message,
        String operation,
        String resource,
        ErrorCategory category,
        String remediation,
        Throwable cause
    ) {
        super(message, operation, resource, category, remediation, cause);
    }
}
