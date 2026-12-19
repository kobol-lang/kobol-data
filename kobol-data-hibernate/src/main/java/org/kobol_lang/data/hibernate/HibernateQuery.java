package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.data.Page;
import org.kobol_lang.data.PageRequest;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.jpa.FetchPlan;
import org.kobol_lang.data.jpa.JpaQuery;
import org.kobol_lang.data.jpa.SortOrder;
import jakarta.persistence.EntityGraph;
import jakarta.persistence.EntityManager;
import jakarta.persistence.TypedQuery;
import jakarta.persistence.criteria.CriteriaBuilder;
import jakarta.persistence.criteria.CriteriaQuery;
import jakarta.persistence.criteria.Order;
import jakarta.persistence.criteria.Path;
import jakarta.persistence.criteria.Predicate;
import jakarta.persistence.criteria.Root;
import jakarta.persistence.metamodel.EntityType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Immutable Hibernate criteria query bound to one unit of work. */
final class HibernateQuery<T> implements JpaQuery<T> {
    private static final Pattern ATTRIBUTE_PATH =
        Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)*");
    private static final String FETCH_GRAPH_HINT = "jakarta.persistence.fetchgraph";

    private final HibernateUnitOfWork unitOfWork;
    private final EntityManager entityManager;
    private final Class<T> javaType;
    private final EntityType<T> entityType;
    private final FetchPlan fetchPlan;
    private final boolean collectionFetch;
    private final List<PredicateRule<T>> predicates;
    private final List<OrderRule<T>> orders;

    HibernateQuery(
        HibernateUnitOfWork unitOfWork,
        EntityManager entityManager,
        Class<T> javaType,
        EntityType<T> entityType,
        FetchPlan fetchPlan,
        boolean collectionFetch
    ) {
        this(
            unitOfWork,
            entityManager,
            javaType,
            entityType,
            fetchPlan,
            collectionFetch,
            new ArrayList<PredicateRule<T>>(),
            new ArrayList<OrderRule<T>>()
        );
    }

    private HibernateQuery(
        HibernateUnitOfWork unitOfWork,
        EntityManager entityManager,
        Class<T> javaType,
        EntityType<T> entityType,
        FetchPlan fetchPlan,
        boolean collectionFetch,
        List<PredicateRule<T>> predicates,
        List<OrderRule<T>> orders
    ) {
        this.unitOfWork = unitOfWork;
        this.entityManager = entityManager;
        this.javaType = javaType;
        this.entityType = entityType;
        this.fetchPlan = fetchPlan;
        this.collectionFetch = collectionFetch;
        this.predicates = predicates;
        this.orders = orders;
    }

    @Override
    public JpaQuery<T> equal(String attribute, Object value) {
        String path = requirePath(attribute);
        return withPredicate((criteria, root) -> {
            Path<?> target = path(root, path);
            return value == null ? criteria.isNull(target) : criteria.equal(target, value);
        });
    }

    @Override
    public JpaQuery<T> notEqual(String attribute, Object value) {
        String path = requirePath(attribute);
        return withPredicate((criteria, root) -> {
            Path<?> target = path(root, path);
            return value == null ? criteria.isNotNull(target) : criteria.notEqual(target, value);
        });
    }

    @Override
    public JpaQuery<T> in(String attribute, Collection<?> values) {
        String path = requirePath(attribute);
        Objects.requireNonNull(values, "Values are required");
        return withPredicate((criteria, root) -> {
            Path<?> target = path(root, path);
            return values.isEmpty() ? criteria.disjunction() : target.in(values);
        });
    }

    @Override
    public JpaQuery<T> range(String attribute, Comparable<?> lower, Comparable<?> upper) {
        String path = requirePath(attribute);
        Objects.requireNonNull(lower, "Lower bound is required");
        Objects.requireNonNull(upper, "Upper bound is required");
        return withPredicate(new RangeRule<T>(path, lower, upper));
    }

    @Override
    public JpaQuery<T> orderBy(String attribute) {
        return orderBy(attribute, SortOrder.ASC);
    }

    @Override
    public JpaQuery<T> orderBy(String attribute, SortOrder order) {
        String path = requirePath(attribute);
        SortOrder direction = Objects.requireNonNull(order, "Sort order is required");
        List<OrderRule<T>> next = new ArrayList<OrderRule<T>>(orders);
        next.add((criteria, root) -> direction == SortOrder.ASC
            ? criteria.asc(path(root, path))
            : criteria.desc(path(root, path)));
        return new HibernateQuery<T>(
            unitOfWork,
            entityManager,
            javaType,
            entityType,
            fetchPlan,
            collectionFetch,
            predicates,
            next
        );
    }

    @Override
    public List<T> list() {
        requireActive("query");
        try {
            return executeList();
        } catch (KobolDataException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw HibernateErrors.repository("query", failure);
        }
    }

    @Override
    public Optional<T> one() {
        List<T> results = list();
        if (results.size() > 1) {
            throw new DataAccessException(
                "JPA one returned " + results.size() + " rows",
                "one",
                "jpa",
                ErrorCategory.TERMINAL,
                "Add predicates that select at most one row.",
                null
            );
        }
        return results.isEmpty() ? Optional.<T>empty() : Optional.of(results.get(0));
    }

    @Override
    public long count() {
        requireActive("count");
        try {
            CriteriaBuilder criteria = entityManager.getCriteriaBuilder();
            CriteriaQuery<Long> query = criteria.createQuery(Long.class);
            Root<T> root = query.from(javaType);
            applyPredicates(criteria, root, query);
            query.select(criteria.count(root));
            Long total = entityManager.createQuery(query).getSingleResult();
            return total == null ? 0L : total.longValue();
        } catch (KobolDataException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw HibernateErrors.repository("count", failure);
        }
    }

    @Override
    public Page<T> page(PageRequest request) {
        Objects.requireNonNull(request, "Page request is required");
        if (collectionFetch) {
            throw new DataAccessException(
                "JPA page cannot fetch a collection",
                "page",
                "jpa",
                ErrorCategory.TERMINAL,
                "Query a page of identifiers or use JDBC for collection reports.",
                null
            );
        }
        if (request.getOffset() > Integer.MAX_VALUE) {
            throw new DataAccessException(
                "JPA page offset is too large",
                "page",
                "jpa",
                ErrorCategory.TERMINAL,
                "Use a smaller offset or a keyset query through JDBC.",
                null
            );
        }

        long total = count();
        if (total <= request.getOffset()) {
            return new Page<T>(List.<T>of(), request.getOffset(), request.getLimit(), total);
        }

        requireActive("page");
        try {
            CriteriaQuery<T> criteria = buildCriteria();
            TypedQuery<T> query = entityManager.createQuery(criteria);
            applyFetchGraph(query);
            query.setFirstResult((int) request.getOffset());
            query.setMaxResults(request.getLimit());
            List<T> items = query.getResultList();
            requireLoaded(items);
            return new Page<T>(items, request.getOffset(), request.getLimit(), total);
        } catch (KobolDataException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw HibernateErrors.repository("page", failure);
        }
    }

    private List<T> executeList() {
        CriteriaQuery<T> criteria = buildCriteria();
        TypedQuery<T> query = entityManager.createQuery(criteria);
        applyFetchGraph(query);
        List<T> results = query.getResultList();
        requireLoaded(results);
        return List.copyOf(results);
    }

    private CriteriaQuery<T> buildCriteria() {
        CriteriaBuilder criteria = entityManager.getCriteriaBuilder();
        CriteriaQuery<T> query = criteria.createQuery(javaType);
        Root<T> root = query.from(javaType);
        applyPredicates(criteria, root, query);
        if (!orders.isEmpty()) {
            query.orderBy(orders.stream()
                .map(rule -> rule.build(criteria, root))
                .collect(Collectors.toList()));
        }
        if (!fetchPlan.isEmpty()) {
            query.distinct(true);
        }
        return query;
    }

    private <R> void applyPredicates(CriteriaBuilder criteria, Root<T> root, CriteriaQuery<R> query) {
        if (predicates.isEmpty()) {
            return;
        }
        Predicate[] conditions = predicates.stream()
            .map(rule -> rule.build(criteria, root))
            .toArray(Predicate[]::new);
        query.where(criteria.and(conditions));
    }

    private void applyFetchGraph(TypedQuery<T> query) {
        if (fetchPlan.isEmpty()) {
            return;
        }
        EntityGraph<T> graph = FetchPlans.graph(entityManager, javaType, fetchPlan);
        query.setHint(FETCH_GRAPH_HINT, graph);
    }

    private void requireLoaded(List<T> results) {
        for (T result : results) {
            LoadedState.requireLoaded(entityManager, entityType, result, fetchPlan, "query");
        }
    }

    private JpaQuery<T> withPredicate(PredicateRule<T> rule) {
        List<PredicateRule<T>> next = new ArrayList<PredicateRule<T>>(predicates);
        next.add(rule);
        return new HibernateQuery<T>(
            unitOfWork,
            entityManager,
            javaType,
            entityType,
            fetchPlan,
            collectionFetch,
            next,
            orders
        );
    }

    private void requireActive(String operation) {
        if (!unitOfWork.isActive()) {
            throw new TransactionException(
                "Query outlived its JPA transaction",
                operation,
                "jpa",
                ErrorCategory.TERMINAL,
                "Run the query inside HibernateRuntime.execute.",
                null
            );
        }
    }

    private static String requirePath(String attribute) {
        if (attribute == null || !ATTRIBUTE_PATH.matcher(attribute).matches()) {
            throw new DataAccessException(
                "JPA query attribute path is invalid",
                "query",
                "jpa",
                ErrorCategory.TERMINAL,
                "Use a declared entity attribute path such as total or lines.sku.",
                null
            );
        }
        return attribute;
    }

    private static Path<?> path(Root<?> root, String attribute) {
        Path<?> current = root;
        for (String part : attribute.split("\\.")) {
            current = current.get(part);
        }
        return current;
    }

    private interface PredicateRule<X> {
        Predicate build(CriteriaBuilder criteria, Root<X> root);
    }

    private interface OrderRule<X> {
        Order build(CriteriaBuilder criteria, Root<X> root);
    }

    private static final class RangeRule<X> implements PredicateRule<X> {
        private final String attribute;
        private final Comparable<?> lower;
        private final Comparable<?> upper;

        private RangeRule(String attribute, Comparable<?> lower, Comparable<?> upper) {
            this.attribute = attribute;
            this.lower = lower;
            this.upper = upper;
        }

        @Override
        @SuppressWarnings({"rawtypes", "unchecked"})
        public Predicate build(CriteriaBuilder criteria, Root<X> root) {
            Path target = path(root, attribute);
            return criteria.between(target.as(Comparable.class), (Comparable) lower, (Comparable) upper);
        }
    }
}
