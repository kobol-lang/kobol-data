package org.kobol_lang.data;

/** Failure while acquiring, committing, or rolling back a transaction. */
public class TransactionException extends KobolDataException {
    private static final long serialVersionUID = 1L;

    public TransactionException(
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
