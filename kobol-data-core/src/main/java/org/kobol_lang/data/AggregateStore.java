package org.kobol_lang.data;

import java.util.Optional;

/**
 * Vendor-neutral aggregate repository.
 *
 * <p>{@code delete} requires the version the caller read. A mismatch must raise
 * {@link OptimisticLockException}; a silent overwrite is never allowed.
 */
public interface AggregateStore<T, I> {

    Optional<T> find(I id);

    T save(T aggregate);

    void delete(I id, long expectedVersion);
}
