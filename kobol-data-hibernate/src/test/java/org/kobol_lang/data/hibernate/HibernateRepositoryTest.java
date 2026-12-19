package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.IsolationLevel;
import org.kobol_lang.data.OptimisticLockException;
import org.kobol_lang.data.Page;
import org.kobol_lang.data.PageRequest;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.jpa.FetchPlan;
import org.kobol_lang.data.jpa.JpaRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HibernateRepositoryTest {
    private HibernateFixture fixture;

    @BeforeEach
    void setUp() {
        fixture = HibernateFixture.create();
    }

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    @Test
    void roundTripsBigDecimalInstantEnumAndVersion() {
        Instant postedAt = Instant.parse("2026-01-02T03:04:05.123456Z");
        OrderEntity inserted = insert(
            new OrderEntity(1L, "ORD-1", new BigDecimal("1234.5678"), postedAt, OrderStatus.NEW)
        );

        OrderEntity loaded = read(1L, fixture.lines());

        assertEquals("ORD-1", loaded.getCode());
        assertEquals(0, new BigDecimal("1234.5678").compareTo(loaded.getTotal()));
        assertEquals(postedAt, loaded.getPostedAt());
        assertEquals(OrderStatus.NEW, loaded.getStatus());
        assertEquals(inserted.getVersion(), loaded.getVersion());
        assertEquals(2, loaded.getLines().size());
        assertEquals(
            new java.util.HashSet<String>(java.util.Arrays.asList("SKU-1", "SKU-2")),
            loaded.getLines().stream().map(OrderLine::getSku).collect(java.util.stream.Collectors.toSet())
        );
    }

    @Test
    void rejectsUnloadedAssociationBeforeReturning() {
        insert(new OrderEntity(2L, "ORD-2", new BigDecimal("10.0000"), Instant.now(), OrderStatus.NEW));

        DataAccessException failure = assertThrows(DataAccessException.class, () -> read(2L, FetchPlan.none()));

        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
        assertTrue(failure.getMessage().contains("lines"));
        assertTrue(failure.getMessage().contains("OrderEntity"));
    }

    @Test
    void staleVersionDeleteFailsTyped() {
        insert(new OrderEntity(3L, "ORD-3", new BigDecimal("5.0000"), Instant.now(), OrderStatus.NEW));

        OptimisticLockException failure = assertThrows(OptimisticLockException.class, () ->
            fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
                JpaRepository<OrderEntity, Long> repository =
                    fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, FetchPlan.none());
                repository.delete(3L, 99L);
                return null;
            })
        );

        assertEquals(ErrorCategory.CONCURRENCY, failure.getCategory());
    }

    @Test
    void concurrentUpdateWithoutFreshVersionFailsTyped() {
        OrderEntity stale = insert(new OrderEntity(
            4L,
            "ORD-4",
            new BigDecimal("20.0000"),
            Instant.parse("2026-02-01T00:00:00Z"),
            OrderStatus.NEW
        ));

        fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
            JpaRepository<OrderEntity, Long> repository =
                fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, fixture.lines());
            OrderEntity current = repository.find(4L).orElseThrow(AssertionError::new);
            current.changeTotal(new BigDecimal("21.0000"));
            return null;
        });

        stale.changeTotal(new BigDecimal("22.0000"));

        assertThrows(OptimisticLockException.class, () ->
            fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
                JpaRepository<OrderEntity, Long> repository =
                    fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, fixture.lines());
                repository.save(stale);
                return null;
            })
        );
    }

    @Test
    void flushFailureIsTypedDataAccessFailure() {
        DataAccessException failure = assertThrows(DataAccessException.class, () ->
            fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
                JpaRepository<OrderEntity, Long> repository =
                    fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, fixture.lines());
                repository.save(new OrderEntity(
                    10L, "DUP", new BigDecimal("1.0000"), Instant.now(), OrderStatus.NEW
                ));
                repository.save(new OrderEntity(
                    11L, "DUP", new BigDecimal("2.0000"), Instant.now(), OrderStatus.NEW
                ));
                repository.flush();
                return null;
            })
        );

        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
        assertNotNull(failure.getCause());
    }

    @Test
    void collectionFetchDoesNotProduceNPlusOne() {
        for (long id = 20L; id < 25L; id++) {
            insert(new OrderEntity(
                id,
                "ORD-" + id,
                new BigDecimal("100.0000"),
                Instant.parse("2026-03-01T00:00:00Z"),
                OrderStatus.ACCEPTED
            ));
        }
        fixture.runtime().resetStatistics();

        List<OrderEntity> orders = fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
            JpaRepository<OrderEntity, Long> repository =
                fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, fixture.lines());
            return repository.query(fixture.lines()).orderBy("id").list();
        });

        assertEquals(5, orders.size());
        DataStatistics statistics = fixture.runtime().statistics();
        assertTrue(
            statistics.getCollectionFetchCount() <= 1,
            "collection fetches signalled N+1: " + statistics
        );
        assertTrue(
            statistics.getPrepareStatementCount() < 5,
            "statement count signalled N+1: " + statistics
        );
    }

    @Test
    void pagesAnAggregateWithoutLazyAssociations() {
        for (long id = 30L; id < 35L; id++) {
            insertCustomer(new CustomerEntity(id, "C-" + id));
        }

        Page<CustomerEntity> page = fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
            JpaRepository<CustomerEntity, Long> repository =
                fixture.runtime().repository(unitOfWork, CustomerEntity.class, Long.class, FetchPlan.none());
            return repository.query(FetchPlan.none())
                .orderBy("id")
                .page(PageRequest.of(1L, 2));
        });

        assertEquals(5L, page.getTotal());
        assertEquals(2, page.getItems().size());
        assertEquals("C-31", page.getItems().get(0).getName());
        assertEquals("C-32", page.getItems().get(1).getName());
    }

    @Test
    void rejectsCollectionFetchForPagedQuery() {
        DataAccessException failure = assertThrows(DataAccessException.class, () ->
            fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
                JpaRepository<OrderEntity, Long> repository =
                    fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, fixture.lines());
                repository.query(fixture.lines()).page(PageRequest.first(1));
                return null;
            })
        );

        assertTrue(failure.getMessage().contains("collection"));
    }

    @Test
    void typedQueryRejectsUnknownAttribute() {
        assertThrows(DataAccessException.class, () ->
            fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
                JpaRepository<OrderEntity, Long> repository =
                    fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, FetchPlan.none());
                repository.query(FetchPlan.none()).equal("missing", "value").list();
                return null;
            })
        );
    }

    @Test
    void fetchPlanRejectsUnknownPath() {
        assertThrows(ConfigurationException.class, () ->
            fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork ->
                fixture.runtime().repository(
                    unitOfWork,
                    OrderEntity.class,
                    Long.class,
                    FetchPlan.of("missing")
                )
            )
        );
    }

    @Test
    void readOnlyTransactionRejectsWrite() {
        DataAccessException failure = assertThrows(DataAccessException.class, () ->
            fixture.runtime().execute(
                TransactionOptions.builder().readOnly(true).build(),
                unitOfWork -> {
                    JpaRepository<OrderEntity, Long> repository =
                        fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, FetchPlan.none());
                    repository.save(new OrderEntity(
                        40L, "ORD-40", new BigDecimal("1.0000"), Instant.now(), OrderStatus.NEW
                    ));
                    return null;
                }
            )
        );

        assertTrue(failure.getMessage().contains("read-only"));
    }

    @Test
    void repositoryCannotEscapeItsTransaction() {
        AtomicReference<JpaRepository<OrderEntity, Long>> escape = new AtomicReference<JpaRepository<OrderEntity, Long>>();

        fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
            escape.set(fixture.runtime().repository(
                unitOfWork,
                OrderEntity.class,
                Long.class,
                FetchPlan.none()
            ));
            return null;
        });

        JpaRepository<OrderEntity, Long> repository = escape.get();
        assertNotNull(repository);
        assertThrows(TransactionException.class, () -> repository.find(1L));
    }

    @Test
    void rejectsPerTransactionIsolationChange() {
        TransactionException failure = assertThrows(TransactionException.class, () ->
            fixture.runtime().execute(
                TransactionOptions.builder().isolation(IsolationLevel.SERIALIZABLE).build(),
                unitOfWork -> null
            )
        );

        assertTrue(failure.getMessage().contains("isolation"));
    }

    @Test
    void schemaValidationRejectsMissingTables() {
        String jdbcUrl = "jdbc:h2:mem:kobol_empty_" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";
        HibernateSettings settings = HibernateSettings.builder()
            .unitName("empty-test")
            .jdbcUrl(jdbcUrl)
            .credentials("sa", "")
            .entityClass(OrderEntity.class)
            .entityClass(OrderLine.class)
            .schemaAction(HibernateSettings.SchemaAction.VALIDATE)
            .build();

        assertThrows(ConfigurationException.class, () -> new HibernateRuntime(settings));
    }

    private OrderEntity insert(OrderEntity order) {
        if (order.getLines().isEmpty()) {
            addLines(order);
        }
        return fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
            JpaRepository<OrderEntity, Long> repository =
                fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, fixture.lines());
            OrderEntity saved = repository.save(order);
            repository.flush();
            return saved;
        });
    }

    private CustomerEntity insertCustomer(CustomerEntity customer) {
        return fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
            JpaRepository<CustomerEntity, Long> repository =
                fixture.runtime().repository(unitOfWork, CustomerEntity.class, Long.class, FetchPlan.none());
            CustomerEntity saved = repository.save(customer);
            repository.flush();
            return saved;
        });
    }

    private OrderEntity read(long id, FetchPlan fetchPlan) {
        return fixture.runtime().execute(TransactionOptions.defaults(), unitOfWork -> {
            JpaRepository<OrderEntity, Long> repository =
                fixture.runtime().repository(unitOfWork, OrderEntity.class, Long.class, fetchPlan);
            return repository.find(id).orElseThrow(() -> new AssertionError("Missing order " + id));
        });
    }

    private static void addLines(OrderEntity order) {
        order.addLine(new OrderLine(order.getId() * 10L, "SKU-1", 2));
        order.addLine(new OrderLine(order.getId() * 10L + 1L, "SKU-2", 3));
    }
}
