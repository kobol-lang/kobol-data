package org.kobol_lang.data;

import java.util.Objects;

/**
 * Base typed error for every Kobol data operation.
 *
 * <p>The message never contains SQL parameters, credentials, entity payloads, or
 * message bodies. Callers get the operation, the resource, the failure category,
 * and one safe remediation hint.
 */
public class KobolDataException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final String operation;
    private final String resource;
    private final ErrorCategory category;
    private final String remediation;

    public KobolDataException(
        String message,
        String operation,
        String resource,
        ErrorCategory category,
        String remediation,
        Throwable cause
    ) {
        super(message, cause);
        this.operation = Contracts.text(operation, "Operation");
        this.resource = Contracts.text(resource, "Resource");
        this.category = Objects.requireNonNull(category, "Category is required");
        this.remediation = Contracts.text(remediation, "Remediation");
    }

    /** Name of the failed operation, for example {@code query} or {@code commit}. */
    public String getOperation() {
        return operation;
    }

    /** Stable resource name, for example {@code jdbc} or {@code outbox}. */
    public String getResource() {
        return resource;
    }

    public ErrorCategory getCategory() {
        return category;
    }

    /** One concrete, safe action a caller can take. */
    public String getRemediation() {
        return remediation;
    }

    public boolean isRetryable() {
        return category == ErrorCategory.RETRYABLE;
    }
}
