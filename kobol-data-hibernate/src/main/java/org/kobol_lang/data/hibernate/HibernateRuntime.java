package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.IsolationLevel;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionRuntime;
import org.kobol_lang.data.TransactionWork;
import org.kobol_lang.data.UnitOfWork;
import org.kobol_lang.data.jpa.FetchPlan;
import org.kobol_lang.data.jpa.JpaRepository;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import org.hibernate.FlushMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.hibernate.jpa.HibernatePersistenceConfiguration;
import org.hibernate.stat.Statistics;
import org.hibernate.tool.schema.Action;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Explicit Hibernate transaction owner and repository factory.
 *
 * <p>Each call opens one entity manager, begins one transaction, and closes the
 * entity manager. No transaction or repository state is stored in a thread-local.
 * A repository is valid only for the unit of work that created it.
 */
public final class HibernateRuntime implements TransactionRuntime, AutoCloseable {
    private final EntityManagerFactory entityManagerFactory;

    public HibernateRuntime(HibernateSettings settings) {
        Objects.requireNonNull(settings, "Hibernate settings are required");
        List<Class<?>> entityClasses = resolveEntities(settings.getEntityClassNames());

        try {
            HibernatePersistenceConfiguration configuration =
                new HibernatePersistenceConfiguration(settings.getUnitName());
            configuration.jdbcUrl(settings.getJdbcUrl());
            if (settings.getUsername() != null) {
                configuration.jdbcUsername(settings.getUsername());
            }
            if (settings.getPassword() != null) {
                configuration.jdbcPassword(settings.getPassword());
            }
            configuration.managedClasses(entityClasses);
            configuration.schemaToolingAction(action(settings.getSchemaAction()));
            configuration.showSql(settings.isShowSql(), false, settings.isShowSql());
            configuration.collectStatistics(settings.isGenerateStatistics());
            configuration.property("hibernate.jdbc.fetch_size", settings.getFetchSize());
            this.entityManagerFactory = configuration.createEntityManagerFactory();
        } catch (ConfigurationException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new ConfigurationException(
                "Hibernate startup failed",
                "configure",
                "Check the JDBC URL, credentials, entity classes, and schema.",
                failure
            );
        }
    }

    @Override
    public <T> T execute(TransactionOptions options, TransactionWork<T> work) {
        Objects.requireNonNull(options, "Transaction options are required");
        Objects.requireNonNull(work, "Transaction work is required");
        if (options.getIsolation() != IsolationLevel.DEFAULT) {
            throw new TransactionException(
                "JPA transaction does not change isolation per transaction",
                "configure",
                "jpa",
                ErrorCategory.TERMINAL,
                "Set isolation on the DataSource or use the JDBC adapter for per-transaction isolation.",
                null
            );
        }

        EntityManager entityManager = open();
        try {
            Session session = entityManager.unwrap(Session.class);
            Transaction transaction = session.getTransaction();
            try {
                transaction.begin();
            } catch (RuntimeException failure) {
                throw HibernateErrors.transaction("begin", failure);
            }
            applyTimeout(transaction, options.getTimeout());
            if (options.isReadOnly()) {
                session.setHibernateFlushMode(FlushMode.MANUAL);
            }

            HibernateUnitOfWork unitOfWork =
                new HibernateUnitOfWork(entityManager, transaction, options.isReadOnly());
            return run(unitOfWork, work);
        } finally {
            closeQuietly(entityManager);
        }
    }

    /**
     * Creates a repository bound to one active unit of work.
     *
     * <p>The repository must not escape the transaction work.
     */
    public <T, I> JpaRepository<T, I> repository(
        UnitOfWork unitOfWork,
        Class<T> entityType,
        Class<I> idType,
        FetchPlan fetchPlan
    ) {
        Objects.requireNonNull(unitOfWork, "Unit of work is required");
        Objects.requireNonNull(entityType, "Entity type is required");
        Objects.requireNonNull(idType, "Id type is required");
        Objects.requireNonNull(fetchPlan, "Fetch plan is required");

        if (!(unitOfWork instanceof HibernateUnitOfWork)) {
            throw new ConfigurationException(
                "Unit of work is not owned by this Hibernate runtime",
                "repository",
                "Create repositories from the HibernateRuntime that owns the transaction.",
                null
            );
        }
        HibernateUnitOfWork hibernateUnitOfWork = (HibernateUnitOfWork) unitOfWork;
        if (!hibernateUnitOfWork.isActive()) {
            throw new TransactionException(
                "Cannot create a repository for an inactive JPA transaction",
                "repository",
                "jpa",
                ErrorCategory.TERMINAL,
                "Create the repository inside HibernateRuntime.execute.",
                null
            );
        }
        return new HibernateRepository<T, I>(
            hibernateUnitOfWork,
            entityManagerFactory,
            entityType,
            idType,
            fetchPlan
        );
    }

    public <T, I> JpaRepository<T, I> repository(UnitOfWork unitOfWork, Class<T> entityType, Class<I> idType) {
        return repository(unitOfWork, entityType, idType, FetchPlan.none());
    }

    /** Returns a snapshot of the current runtime counters. */
    public DataStatistics statistics() {
        Statistics statistics = sessionFactory().getStatistics();
        return new DataStatistics(
            statistics.getPrepareStatementCount(),
            statistics.getEntityLoadCount(),
            statistics.getCollectionFetchCount(),
            statistics.getQueryExecutionCount(),
            statistics.getFlushCount(),
            statistics.getTransactionCount()
        );
    }

    /** Resets runtime counters, including the N+1 guard counters used by tests. */
    public void resetStatistics() {
        sessionFactory().getStatistics().clear();
    }

    public boolean isClosed() {
        return !entityManagerFactory.isOpen();
    }

    @Override
    public void close() {
        entityManagerFactory.close();
    }

    private <T> T run(HibernateUnitOfWork unitOfWork, TransactionWork<T> work) {
        T result;
        try {
            result = work.execute(unitOfWork);
        } catch (Exception failure) {
            rollbackAfterFailure(unitOfWork, failure);
            throw propagate(failure);
        } catch (Error failure) {
            silentRollback(unitOfWork);
            throw failure;
        }

        try {
            if (unitOfWork.isRollbackOnly()) {
                unitOfWork.rollback();
            } else if (unitOfWork.isActive()) {
                unitOfWork.commit();
            }
        } catch (RuntimeException failure) {
            silentRollback(unitOfWork);
            throw failure;
        }
        return result;
    }

    private EntityManager open() {
        try {
            return entityManagerFactory.createEntityManager();
        } catch (RuntimeException failure) {
            throw HibernateErrors.transaction("open", failure);
        }
    }

    private SessionFactory sessionFactory() {
        return entityManagerFactory.unwrap(SessionFactory.class);
    }

    private static void applyTimeout(Transaction transaction, Duration timeout) {
        if (timeout.isZero()) {
            return;
        }
        long seconds = timeout.getSeconds();
        if (seconds < 1L) {
            seconds = 1L;
        }
        if (seconds > Integer.MAX_VALUE) {
            seconds = Integer.MAX_VALUE;
        }
        transaction.setTimeout((int) seconds);
    }

    private static List<Class<?>> resolveEntities(List<String> classNames) {
        List<Class<?>> classes = new ArrayList<Class<?>>(classNames.size());
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = HibernateRuntime.class.getClassLoader();
        }
        for (String className : classNames) {
            try {
                classes.add(Class.forName(className, false, loader));
            } catch (ClassNotFoundException failure) {
                throw new ConfigurationException(
                    "Hibernate entity class was not found: " + className,
                    "configure",
                    "Add the class to the runtime classpath or correct entity-classes in kobol.toml.",
                    failure
                );
            }
        }
        return classes;
    }

    private static Action action(HibernateSettings.SchemaAction action) {
        switch (action) {
            case NONE:
                return Action.NONE;
            case UPDATE:
                return Action.UPDATE;
            case CREATE:
                return Action.CREATE;
            case CREATE_DROP:
                return Action.CREATE_DROP;
            case VALIDATE:
            default:
                return Action.VALIDATE;
        }
    }

    private static void rollbackAfterFailure(HibernateUnitOfWork unitOfWork, Exception failure) {
        try {
            unitOfWork.rollback();
        } catch (RuntimeException rollbackFailure) {
            failure.addSuppressed(rollbackFailure);
        }
    }

    private static void silentRollback(HibernateUnitOfWork unitOfWork) {
        try {
            unitOfWork.rollback();
        } catch (RuntimeException ignored) {
            // The original failure is the one worth reporting.
        }
    }

    private static RuntimeException propagate(Exception failure) {
        if (failure instanceof KobolDataException) {
            return (KobolDataException) failure;
        }
        if (failure instanceof RuntimeException) {
            return (RuntimeException) failure;
        }
        return new TransactionException(
            "Transaction work failed",
            "work",
            "jpa",
            ErrorCategory.TERMINAL,
            "Correct the failing operation before retrying.",
            failure
        );
    }

    private static void closeQuietly(EntityManager entityManager) {
        try {
            entityManager.close();
        } catch (RuntimeException ignored) {
            // Closing is best effort. The transaction outcome is already known.
        }
    }
}
