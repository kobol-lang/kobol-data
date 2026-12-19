package org.kobol_lang.data.jpa;

import org.kobol_lang.data.AggregateStore;
import org.kobol_lang.data.Page;
import org.kobol_lang.data.PageRequest;

import java.util.List;
import java.util.Optional;

/**
 * Vendor-neutral aggregate repository backed by Jakarta Persistence.
 *
 * <p>The repository is bound to one active transaction. It must not escape the
 * transaction work that created it. Every returned aggregate is fully loaded
 * for its fetch plan; an unloaded association is a typed failure, never a lazy
 * proxy.
 */
public interface JpaRepository<T, I> extends AggregateStore<T, I> {

    /** Loads one aggregate with the configured default fetch plan. */
    @Override
    Optional<T> find(I id);

    /** Loads one aggregate and explicitly fetches every path in {@code fetchPlan}. */
    Optional<T> find(I id, FetchPlan fetchPlan);

    /** Starts a typed query that returns fully loaded aggregates for {@code fetchPlan}. */
    JpaQuery<T> query(FetchPlan fetchPlan);

    /** Starts a typed query with no association fetch. */
    default JpaQuery<T> query() {
        return query(FetchPlan.none());
    }

    /** Loads every aggregate that matches the plan with no filter. */
    default List<T> findAll(FetchPlan fetchPlan) {
        return query(fetchPlan).list();
    }

    /** Loads one bounded page with the configured aggregate query. */
    default Page<T> page(FetchPlan fetchPlan, PageRequest request) {
        return query(fetchPlan).page(request);
    }

    /** Flushes pending inserts, updates, and deletes. Failures are typed. */
    void flush();
}
