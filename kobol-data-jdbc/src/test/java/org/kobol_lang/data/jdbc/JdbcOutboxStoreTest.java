package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.Failure;
import org.kobol_lang.data.OutboxLease;
import org.kobol_lang.data.OutboxMessage;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionWork;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcOutboxStoreTest {
    private static final String OUTBOX = "kobol_outbox";

    private JdbcDataSource dataSource;
    private JdbcTransactionManager transactions;

    @BeforeEach
    void setUp() {
        dataSource = TestDatabase.dataSource();
        TestDatabase.createOutboxSchema(dataSource, OUTBOX);
        TestDatabase.execute(dataSource, "CREATE TABLE ledger (id INT PRIMARY KEY)");
        transactions = new JdbcTransactionManager(dataSource);
    }

    @Test
    void appendsInActiveTransactionAndCommitsWithBusinessWork() {
        JdbcOutboxStore store = new JdbcOutboxStore();

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            new JdbcOperations().update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
            store.append(unitOfWork, message("m-1", "order-1"));
            return null;
        });

        assertEquals(1L, TestDatabase.count(dataSource, "ledger"));
        assertEquals(1L, TestDatabase.count(dataSource, OUTBOX));
        assertEquals("PENDING", status("m-1"));
    }

    @Test
    void rollbackLeavesNoOutboxRecord() {
        JdbcOutboxStore store = new JdbcOutboxStore();

        assertThrows(IllegalStateException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                new JdbcOperations().update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                store.append(unitOfWork, message("m-1", "order-1"));
                throw new IllegalStateException("crash before commit");
            })
        );

        assertEquals(0L, TestDatabase.count(dataSource, "ledger"));
        assertEquals(0L, TestDatabase.count(dataSource, OUTBOX));
    }

    @Test
    void leaseClaimsOnceAndExpiresForTheNextRelay() throws Exception {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1", "order-1");

        OutboxLease first = leaseOne(store, Duration.ofMillis(100L));
        assertEquals(0, lease(store, Duration.ofMillis(100L)).size(), "Active lease must not be stolen");

        Thread.sleep(200L);
        OutboxLease second = leaseOne(store, Duration.ofSeconds(5L));

        assertNotEquals(first.getLeaseId(), second.getLeaseId());
        assertFalse(result(unitOfWork -> store.heartbeat(unitOfWork, first, Duration.ofSeconds(1L))));
        assertFalse(result(unitOfWork -> store.complete(unitOfWork, first)));
        assertTrue(result(unitOfWork -> store.complete(unitOfWork, second)));
        assertEquals("COMPLETED", status("m-1"));
    }

    @Test
    void heartbeatExtendsLeasePastItsOriginalExpiry() throws Exception {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1", "order-1");

        OutboxLease lease = leaseOne(store, Duration.ofMillis(200L));
        Thread.sleep(100L);
        assertTrue(result(unitOfWork -> store.heartbeat(unitOfWork, lease, Duration.ofSeconds(1L))));

        Thread.sleep(250L);
        assertEquals(0, lease(store, Duration.ofSeconds(1L)).size(), "Heartbeat must keep the lease alive");
        assertTrue(result(unitOfWork -> store.complete(unitOfWork, lease)));
    }

    @Test
    void retryableFailureReturnsToPendingThenDeadLetters() throws Exception {
        JdbcOutboxStore store = new JdbcOutboxStore(
            OutboxStoreSettings.builder()
                .maxAttempts(2)
                .retryDelay(Duration.ofMillis(5L))
                .maxRetryDelay(Duration.ofMillis(5L))
                .build()
        );
        append(store, "m-1", "order-1");

        OutboxLease first = leaseOne(store, Duration.ofSeconds(5L));
        assertEquals(1, first.getAttempts());
        assertTrue(fail(store, first, ErrorCategory.RETRYABLE));
        assertEquals("PENDING", status("m-1"));

        Thread.sleep(15L);
        OutboxLease second = leaseOne(store, Duration.ofSeconds(5L));
        assertEquals(2, second.getAttempts());
        assertTrue(fail(store, second, ErrorCategory.RETRYABLE));
        assertEquals("DEAD_LETTER", status("m-1"));

        assertTrue(result(unitOfWork -> store.replay(unitOfWork, "m-1")));
        assertEquals("PENDING", status("m-1"));

        OutboxLease replayed = leaseOne(store, Duration.ofSeconds(5L));
        assertEquals(1, replayed.getAttempts());
        assertTrue(result(unitOfWork -> store.complete(unitOfWork, replayed)));
        assertEquals("COMPLETED", status("m-1"));
    }

    @Test
    void terminalFailureDeadLettersImmediately() {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1", "order-1");

        OutboxLease lease = leaseOne(store, Duration.ofSeconds(5L));
        assertTrue(fail(store, lease, ErrorCategory.TERMINAL));
        assertEquals("DEAD_LETTER", status("m-1"));
    }

    @Test
    void replayRejectsMessagesThatAreNotDeadLettered() {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1", "order-1");
        OutboxLease lease = leaseOne(store, Duration.ofSeconds(5L));
        transactions.execute(TransactionOptions.defaults(),
            unitOfWork -> store.complete(unitOfWork, lease));

        assertFalse(result(unitOfWork -> store.replay(unitOfWork, "m-1")));
    }

    @Test
    void orderingIsScopedToPartitionKeyNeverGlobal() {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "a-1", "order-a");
        append(store, "a-2", "order-a");
        append(store, "b-1", "order-b");

        List<OutboxLease> firstBatch = lease(store, Duration.ofSeconds(5L));
        assertEquals(2, firstBatch.size(), "Each partition may advance independently");
        assertEquals(
            new HashSet<String>(Arrays.asList("a-1", "b-1")),
            ids(firstBatch),
            "A later message must not overtake an earlier message for the same key"
        );

        for (OutboxLease lease : firstBatch) {
            transactions.execute(TransactionOptions.defaults(),
                unitOfWork -> store.complete(unitOfWork, lease));
        }

        List<OutboxLease> secondBatch = lease(store, Duration.ofSeconds(5L));
        assertEquals(Collections.singleton("a-2"), ids(secondBatch));
    }

    private boolean result(TransactionWork<Boolean> work) {
        return Boolean.TRUE.equals(transactions.execute(TransactionOptions.defaults(), work));
    }

    private void append(JdbcOutboxStore store, String id, String key) {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            store.append(unitOfWork, message(id, key));
            return null;
        });
    }

    private OutboxLease leaseOne(JdbcOutboxStore store, Duration leaseTime) {
        List<OutboxLease> leases = lease(store, leaseTime);
        assertEquals(1, leases.size());
        return leases.get(0);
    }

    private List<OutboxLease> lease(JdbcOutboxStore store, Duration leaseTime) {
        return transactions.execute(
            TransactionOptions.defaults(),
            unitOfWork -> store.lease(unitOfWork, 10, leaseTime)
        );
    }

    private boolean fail(JdbcOutboxStore store, OutboxLease lease, ErrorCategory category) {
        return transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            store.fail(unitOfWork, lease, new Failure(category, "delivery failed", Instant.now()))
        );
    }

    private String status(String id) {
        return TestDatabase.column(
            dataSource,
            "SELECT status FROM " + OUTBOX + " WHERE message_id = '" + id + "'",
            "status"
        );
    }

    private static Set<String> ids(List<OutboxLease> leases) {
        Set<String> ids = new HashSet<String>();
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
}
