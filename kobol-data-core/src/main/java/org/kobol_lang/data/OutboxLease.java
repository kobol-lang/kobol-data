package org.kobol_lang.data;

import java.time.Instant;

/** One leased outbox message with an expiry owned by the relay. */
public final class OutboxLease {
    private final OutboxMessage message;
    private final String leaseId;
    private final Instant expiresAt;
    private final int attempts;

    public OutboxLease(OutboxMessage message, String leaseId, Instant expiresAt) {
        this(message, leaseId, expiresAt, 0);
    }

    public OutboxLease(OutboxMessage message, String leaseId, Instant expiresAt, int attempts) {
        this.message = Contracts.nonNull(message, "Message");
        this.leaseId = Contracts.text(leaseId, "Lease id");
        this.expiresAt = Contracts.nonNull(expiresAt, "Expiry");
        if (attempts < 0) {
            throw new IllegalArgumentException("Attempts must not be negative");
        }
        this.attempts = attempts;
    }

    public OutboxMessage getMessage() {
        return message;
    }

    public String getLeaseId() {
        return leaseId;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }

    /** Number of delivery attempts, including the current lease. */
    public int getAttempts() {
        return attempts;
    }
}
