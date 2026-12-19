package org.kobol_lang.data;

/** Failure caused by a stale aggregate version or a concurrent write. */
public class OptimisticLockException extends KobolDataException {
    private static final long serialVersionUID = 1L;

    public OptimisticLockException(String message, String operation, String resource, Throwable cause) {
        super(
            message,
            operation,
            resource,
            ErrorCategory.CONCURRENCY,
            "Reload the aggregate and retry with its current version.",
            cause
        );
    }
}
