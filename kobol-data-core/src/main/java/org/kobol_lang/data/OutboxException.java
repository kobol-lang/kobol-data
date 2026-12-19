package org.kobol_lang.data;

/** Failure from an outbox append, lease, completion, or failure transition. */
public class OutboxException extends KobolDataException {
    private static final long serialVersionUID = 1L;

    public OutboxException(
        String message,
        String operation,
        ErrorCategory category,
        String remediation,
        Throwable cause
    ) {
        super(message, operation, "outbox", category, remediation, cause);
    }
}
