package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.Failure;
import org.kobol_lang.data.InboxMessage;
import org.kobol_lang.data.OutboxLease;
import org.kobol_lang.data.OutboxMessage;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionWork;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Outbox and inbox contract tests against a real PostgreSQL server. */
@EnabledIfEnvironmentVariable(named = "KOBOL_PG_URL", matches = ".+")
class PostgresOutboxContractTest {
    private static final String OUTBOX = "kobol_outbox";
    private static final String INBOX = "kobol_inbox";

    private PGSimpleDataSource dataSource;
    private JdbcTransactionManager transactions;

    @BeforeEach
    void setUp() {
        dataSource = new PGSimpleDataSource();
        dataSource.setUrl(require("KOBOL_PG_URL"));
        String user = System.getenv("KOBOL_PG_USER");
        if (user != null) {
            dataSource.setUser(user);
        }
        String password = System.getenv("KOBOL_PG_PASSWORD");
        if (password != null) {
            dataSource.setPassword(password);
        }
        transactions = new JdbcTransactionManager(dataSource);
        TestDatabase.execute(dataSource, "DROP TABLE IF EXISTS " + OUTBOX);
        TestDatabase.execute(dataSource, "DROP TABLE IF EXISTS " + INBOX);
        TestDatabase.createOutboxSchema(dataSource, OUTBOX);
        TestDatabase.createInboxSchema(dataSource, INBOX);
    }

    @Test
    void appendLeaseAndCompleteRoundTrip() {
        JdbcOutboxStore store = new JdbcOutboxStore();
        OutboxMessage message = message("m-1", "order-1");

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            store.append(unitOfWork, message);
            return null;
        });

        OutboxLease lease = transactions.execute(
            TransactionOptions.defaults(),
            unitOfWork -> store.lease(unitOfWork, 10, Duration.ofSeconds(5L)).get(0)
        );

        assertEquals("m-1", lease.getMessage().getId());
        assertEquals("orders.accepted", lease.getMessage().getDestination());
        assertEquals("order-1", lease.getMessage().getKey());
        assertEquals("trace-1", lease.getMessage().getHeaders().get("trace-id"));
        assertArrayEquals(new byte[] {1, 2, 3}, lease.getMessage().getPayload());
        assertEquals(1, lease.getAttempts());

        assertTrue(result(unitOfWork -> store.complete(unitOfWork, lease)));
        assertEquals("COMPLETED", status("m-1"));
    }

    @Test
    void rollbackLeavesNoOutboxRecord() {
        JdbcOutboxStore store = new JdbcOutboxStore();

        assertThrows(IllegalStateException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                store.append(unitOfWork, message("m-1", "order-1"));
                throw new IllegalStateException("crash before commit");
            })
        );

        assertEquals(0L, TestDatabase.count(dataSource, OUTBOX));
    }

    @Test
    void deadLetterCanBeReplayed() {
        JdbcOutboxStore store = new JdbcOutboxStore(
            OutboxStoreSettings.builder()
                .maxAttempts(1)
                .retryDelay(Duration.ofMillis(5L))
                .maxRetryDelay(Duration.ofMillis(5L))
                .build()
        );
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            store.append(unitOfWork, message("m-1", "order-1"));
            return null;
        });
        OutboxLease lease = transactions.execute(
            TransactionOptions.defaults(),
            unitOfWork -> store.lease(unitOfWork, 10, Duration.ofSeconds(5L)).get(0)
        );

        assertTrue(result(unitOfWork ->
            store.fail(unitOfWork, lease, new Failure(
                ErrorCategory.RETRYABLE,
                "broker unavailable",
                Instant.now()
            ))
        ));
        assertEquals("DEAD_LETTER", status("m-1"));
        assertTrue(result(unitOfWork -> store.replay(unitOfWork, "m-1")));
        assertEquals("PENDING", status("m-1"));
    }

    @Test
    void orderingIsScopedToPartitionKey() {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "a-1", "order-a");
        append(store, "a-2", "order-a");
        append(store, "b-1", "order-b");

        List<OutboxLease> first = lease(store);
        assertEquals(
            new HashSet<String>(Arrays.asList("a-1", "b-1")),
            ids(first)
        );
        for (OutboxLease lease : first) {
            assertTrue(result(unitOfWork -> store.complete(unitOfWork, lease)));
        }

        assertEquals(
            Collections.singleton("a-2"),
            ids(lease(store))
        );
    }

    @Test
    void duplicateInboxMessageDoesNotAbortTheTransaction() {
        JdbcInboxStore inbox = new JdbcInboxStore();
        InboxMessage message = InboxMessage.from(message("m-1", "order-1"), Instant.now());
        AtomicInteger work = new AtomicInteger();

        assertTrue(result(unitOfWork -> {
            boolean first = inbox.apply(unitOfWork, message, active -> work.incrementAndGet());
            boolean second = inbox.apply(unitOfWork, message, active -> work.incrementAndGet());
            return first && !second;
        }));

        assertEquals(1, work.get());
        assertEquals(1L, TestDatabase.count(dataSource, INBOX));
    }

    private void append(JdbcOutboxStore store, String id, String key) {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            store.append(unitOfWork, message(id, key));
            return null;
        });
    }

    private List<OutboxLease> lease(JdbcOutboxStore store) {
        return transactions.execute(
            TransactionOptions.defaults(),
            unitOfWork -> store.lease(unitOfWork, 10, Duration.ofSeconds(5L))
        );
    }

    private boolean result(TransactionWork<Boolean> work) {
        return Boolean.TRUE.equals(transactions.execute(TransactionOptions.defaults(), work));
    }

    private String status(String id) {
        return TestDatabase.column(
            dataSource,
            "SELECT status FROM " + OUTBOX + " WHERE message_id = '" + id + "'",
            "status"
        );
    }

    private static java.util.Set<String> ids(List<OutboxLease> leases) {
        java.util.Set<String> ids = new HashSet<String>();
        for (OutboxLease lease : leases) {
            ids.add(lease.getMessage().getId());
        }
        return ids;
    }

    private static OutboxMessage message(String id, String key) {
        return OutboxMessage.builder(id, "orders.accepted", new byte[] {1, 2, 3}, Instant.now())
            .key(key)
            .contentType("application/json")
            .headers(Collections.singletonMap("trace-id", "trace-1"))
            .correlationId("correlation-1")
            .causationId("causation-1")
            .aggregate("Order", "order-1", 2L)
            .build();
    }

    private static String require(String name) {
        String value = System.getenv(name);
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalStateException(name + " is required");
        }
        return value;
    }
}
