package org.kobol_lang.data.jpa;

import org.kobol_lang.data.Page;
import org.kobol_lang.data.PageRequest;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Immutable typed criteria query over one aggregate type.
 *
 * <p>Attribute names are resolved against the JPA metamodel. A misspelled name
 * or a type mismatch fails with a typed data-access error before the query runs.
 * Pagination fetches a collection in memory on some providers, so a plan that
 * contains a collection is rejected by {@link #page(PageRequest)}.
 */
public interface JpaQuery<T> {

    /** Adds an equality predicate. A null value becomes {@code IS NULL}. */
    JpaQuery<T> equal(String attribute, Object value);

    /** Adds an inequality predicate. A null value becomes {@code IS NOT NULL}. */
    JpaQuery<T> notEqual(String attribute, Object value);

    /** Adds a set-membership predicate. An empty set matches no row. */
    JpaQuery<T> in(String attribute, Collection<?> values);

    /** Adds an inclusive range predicate. */
    JpaQuery<T> range(String attribute, Comparable<?> lower, Comparable<?> upper);

    /** Adds ascending order for one attribute. */
    JpaQuery<T> orderBy(String attribute);

    /** Adds order for one attribute. */
    JpaQuery<T> orderBy(String attribute, SortOrder order);

    /** Runs the query and returns fully loaded aggregates. */
    List<T> list();

    /** Returns zero or one row. More than one row is a typed failure. */
    Optional<T> one();

    /** Returns the total row count for the predicates. */
    long count();

    /** Returns one bounded page plus the total count. */
    Page<T> page(PageRequest request);
}
