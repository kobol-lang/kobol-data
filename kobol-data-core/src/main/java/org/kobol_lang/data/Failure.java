package org.kobol_lang.data;

import java.time.Instant;

/** Immutable failure recorded against an outbox message. */
public final class Failure {
    private final ErrorCategory category;
    private final String message;
    private final Instant occurredAt;

    public Failure(ErrorCategory category, String message, Instant occurredAt) {
        this.category = Contracts.nonNull(category, "Failure category");
        this.message = Contracts.text(message, "Failure message");
        this.occurredAt = Contracts.nonNull(occurredAt, "Failure time");
    }

    public ErrorCategory getCategory() {
        return category;
    }

    public String getMessage() {
        return message;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public boolean isRetryable() {
        return category == ErrorCategory.RETRYABLE;
    }
}
