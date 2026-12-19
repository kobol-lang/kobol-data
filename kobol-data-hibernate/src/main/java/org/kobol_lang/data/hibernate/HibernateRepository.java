package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.data.OptimisticLockException;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.jpa.FetchPlan;
import org.kobol_lang.data.jpa.JpaRepository;
import org.kobol_lang.data.jpa.JpaQuery;
import jakarta.persistence.EntityGraph;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.PersistenceUnitUtil;
import jakarta.persistence.metamodel.EntityType;
import jakarta.persistence.metamodel.SingularAttribute;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Hibernate-backed repository bound to one explicit unit of work. */
final class HibernateRepository<T, I> implements JpaRepository<T, I> {
    private static final String FETCH_GRAPH_HINT = "jakarta.persistence.fetchgraph";

    private final HibernateUnitOfWork unitOfWork;
    private final EntityManager entityManager;
    private final PersistenceUnitUtil persistenceUnitUtil;
    private final Class<T> javaType;
    private final EntityType<T> entityType;
    private final FetchPlan defaultFetchPlan;

    HibernateRepository(
        HibernateUnitOfWork unitOfWork,
        EntityManagerFactory entityManagerFactory,
        Class<T> javaType,
        Class<I> idType,
        FetchPlan defaultFetchPlan
    ) {
        this.unitOfWork = Objects.requireNonNull(unitOfWork, "Unit of work is required");
        Objects.requireNonNull(entityManagerFactory, "Entity manager factory is required");
        this.entityManager = unitOfWork.entityManager();
        this.persistenceUnitUtil = entityManagerFactory.getPersistenceUnitUtil();
        this.javaType = Objects.requireNonNull(javaType, "Entity type is required");
        this.defaultFetchPlan = Objects.requireNonNull(defaultFetchPlan, "Default fetch plan is required");
        try {
            this.entityType = entityManagerFactory.getMetamodel().entity(javaType);
            this.entityType.getId(Objects.requireNonNull(idType, "Id type is required"));
        } catch (IllegalArgumentException failure) {
            throw new ConfigurationException(
                "Entity " + javaType.getName() + " is not a managed JPA type with id " + idType,
                "configure",
                "Register the entity class and use its declared identifier type.",
                failure
            );
        }
        requireVersionAttribute(entityType);
        FetchPlans.validate(entityType, defaultFetchPlan);
    }

    @Override
    public Optional<T> find(I id) {
        return find(id, defaultFetchPlan);
    }

    @Override
    public Optional<T> find(I id, FetchPlan fetchPlan) {
        requireActive("find");
        Objects.requireNonNull(id, "Id is required");
        FetchPlan plan = Objects.requireNonNull(fetchPlan, "Fetch plan is required");
        FetchPlans.validate(entityType, plan);

        try {
            T result = entityManager.find(javaType, id, hints(plan));
            if (result == null) {
                return Optional.empty();
            }
            LoadedState.requireLoaded(entityManager, entityType, result, plan, "find");
            return Optional.of(result);
        } catch (KobolDataException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw HibernateErrors.repository("find", failure);
        }
    }

    @Override
    public JpaQuery<T> query(FetchPlan fetchPlan) {
        requireActive("query");
        FetchPlan plan = Objects.requireNonNull(fetchPlan, "Fetch plan is required");
        boolean hasCollection = FetchPlans.validate(entityType, plan);
        return new HibernateQuery<T>(
            unitOfWork,
            entityManager,
            javaType,
            entityType,
            plan,
            hasCollection
        );
    }

    @Override
    public T save(T aggregate) {
        requireWritable("save");
        Objects.requireNonNull(aggregate, "Aggregate is required");

        try {
            Object id = persistenceUnitUtil.getIdentifier(aggregate);
            if (id == null) {
                entityManager.persist(aggregate);
                return aggregate;
            }
            return entityManager.merge(aggregate);
        } catch (KobolDataException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw HibernateErrors.repository("save", failure);
        }
    }

    @Override
    public void delete(I id, long expectedVersion) {
        requireWritable("delete");
        Objects.requireNonNull(id, "Id is required");

        try {
            T aggregate = entityManager.find(javaType, id);
            if (aggregate == null) {
                return;
            }

            Object version = persistenceUnitUtil.getVersion(aggregate);
            if (!(version instanceof Number)) {
                throw new ConfigurationException(
                    "Entity " + javaType.getName() + " has no numeric version value",
                    "delete",
                    "Declare a numeric @Version attribute for optimistic locking.",
                    null
                );
            }
            long actualVersion = ((Number) version).longValue();
            if (actualVersion != expectedVersion) {
                throw new OptimisticLockException(
                    "JPA delete expected version " + expectedVersion + " but found " + actualVersion,
                    "delete",
                    "jpa",
                    null
                );
            }
            entityManager.remove(aggregate);
        } catch (KobolDataException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw HibernateErrors.repository("delete", failure);
        }
    }

    @Override
    public void flush() {
        requireActive("flush");
        try {
            entityManager.flush();
        } catch (KobolDataException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw HibernateErrors.repository("flush", failure);
        }
    }

    private Map<String, Object> hints(FetchPlan fetchPlan) {
        if (fetchPlan.isEmpty()) {
            return Collections.emptyMap();
        }
        EntityGraph<T> graph = FetchPlans.graph(entityManager, javaType, fetchPlan);
        return Collections.singletonMap(FETCH_GRAPH_HINT, graph);
    }

    private static void requireVersionAttribute(EntityType<?> type) {
        for (SingularAttribute<?, ?> attribute : type.getSingularAttributes()) {
            if (attribute.isVersion()) {
                return;
            }
        }
        throw new ConfigurationException(
            "Entity " + type.getJavaType().getName() + " has no @Version attribute",
            "configure",
            "Declare a numeric @Version attribute for optimistic locking.",
            null
        );
    }

    private void requireActive(String operation) {
        if (!unitOfWork.isActive()) {
            throw new TransactionException(
                "Repository outlived its JPA transaction",
                operation,
                "jpa",
                ErrorCategory.TERMINAL,
                "Create the repository inside HibernateRuntime.execute and do not let it escape.",
                null
            );
        }
    }

    private void requireWritable(String operation) {
        requireActive(operation);
        if (unitOfWork.isReadOnly()) {
            throw new DataAccessException(
                "JPA transaction is read-only",
                operation,
                "jpa",
                ErrorCategory.TERMINAL,
                "Remove readOnly from the transaction options before writing.",
                null
            );
        }
    }
}
