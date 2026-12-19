package org.kobol_lang.data;

import java.time.Duration;
import java.util.List;

/**
 * Vendor-neutral transactional outbox port.
 *
 * <p>{@link #append(UnitOfWork, OutboxMessage)} joins the active database
 * transaction. A relay leases messages with a short expiry so one crashed
 * worker cannot block delivery forever. Every transition takes the unit of work
 * explicitly; the adapter never stores connection state in a thread-local.
 *
 * <p>Ordering is scoped to the message partition key. Messages without a key
 * are independent. {@code lease} never returns a later message for the same key
 * while an earlier message for that key is still pending or leased.
 */
public interface OutboxStore {

    /**
     * Appends one message in the active transaction.
     *
     * <p>The insert commits or rolls back with the caller's business work.
     */
    void append(UnitOfWork unitOfWork, OutboxMessage message);

    /**
     * Leases up to {@code limit} deliverable messages.
     *
     * <p>An expired lease becomes claimable. A non-expired lease is never
     * returned to another relay.
     */
    List<OutboxLease> lease(UnitOfWork unitOfWork, int limit, Duration leaseTime);

    /**
     * Extends a lease when the caller still owns it.
     *
     * @return {@code false} when the lease expired or another relay owns it
     */
    boolean heartbeat(UnitOfWork unitOfWork, OutboxLease lease, Duration leaseTime);

    /**
     * Marks a leased message complete.
     *
     * @return {@code false} when the caller no longer owns the lease
     */
    boolean complete(UnitOfWork unitOfWork, OutboxLease lease);

    /**
     * Records a delivery failure.
     *
     * <p>A retryable failure returns the message to the pending state with
     * bounded backoff. A terminal failure, or the last allowed attempt, moves
     * the message to the dead-letter state.
     *
     * @return {@code false} when the caller no longer owns the lease
     */
    boolean fail(UnitOfWork unitOfWork, OutboxLease lease, Failure failure);

    /**
     * Returns one dead-letter message to the pending state for operator replay.
     *
     * @return {@code false} when the message is not in the dead-letter state
     */
    boolean replay(UnitOfWork unitOfWork, String messageId);
}
