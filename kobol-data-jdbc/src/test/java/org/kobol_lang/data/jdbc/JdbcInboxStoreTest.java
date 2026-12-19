package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.InboxMessage;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionWork;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcInboxStoreTest {
    private static final String INBOX = "kobol_inbox";

    private JdbcDataSource dataSource;
    private JdbcTransactionManager transactions;
    private JdbcInboxStore inbox;

    @BeforeEach
    void setUp() {
        dataSource = TestDatabase.dataSource();
        TestDatabase.createInboxSchema(dataSource, INBOX);
        TestDatabase.execute(dataSource, "CREATE TABLE ledger (id INT PRIMARY KEY)");
        transactions = new JdbcTransactionManager(dataSource);
        inbox = new JdbcInboxStore();
    }

    @Test
    void duplicateDeliveryExecutesBusinessWorkOnce() {
        InboxMessage message = message("m-1");
        AtomicInteger work = new AtomicInteger();

        assertTrue(result(unitOfWork ->
            inbox.apply(unitOfWork, message, active -> {
                new JdbcOperations().update(active, "INSERT INTO ledger (id) VALUES (?)", 1);
                work.incrementAndGet();
            })
        ));

        assertFalse(result(unitOfWork ->
            inbox.apply(unitOfWork, message, active -> work.incrementAndGet())
        ));

        assertEquals(1, work.get());
        assertEquals(1L, TestDatabase.count(dataSource, INBOX));
        assertEquals(1L, TestDatabase.count(dataSource, "ledger"));
    }

    @Test
    void duplicateInsideOneTransactionDoesNotAbortTheTransaction() {
        InboxMessage message = message("m-1");
        AtomicInteger work = new AtomicInteger();

        assertTrue(result(unitOfWork -> {
            boolean first = inbox.apply(unitOfWork, message, active -> work.incrementAndGet());
            boolean second = inbox.apply(unitOfWork, message, active -> work.incrementAndGet());
            return first && !second;
        }));

        assertEquals(1, work.get());
        assertEquals(1L, TestDatabase.count(dataSource, INBOX));
    }

    @Test
    void failedWorkRollsBackInboxAndBusinessRows() {
        InboxMessage message = message("m-1");

        assertThrows(IllegalStateException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork ->
                inbox.apply(unitOfWork, message, active -> {
                    new JdbcOperations().update(active, "INSERT INTO ledger (id) VALUES (?)", 1);
                    throw new IllegalStateException("business failed");
                })
            )
        );

        assertEquals(0L, TestDatabase.count(dataSource, INBOX));
        assertEquals(0L, TestDatabase.count(dataSource, "ledger"));

        assertTrue(result(unitOfWork ->
            inbox.apply(unitOfWork, message, active ->
                new JdbcOperations().update(active, "INSERT INTO ledger (id) VALUES (?)", 1))
        ));

        assertEquals(1L, TestDatabase.count(dataSource, INBOX));
        assertEquals(1L, TestDatabase.count(dataSource, "ledger"));
    }

    private boolean result(TransactionWork<Boolean> work) {
        return Boolean.TRUE.equals(transactions.execute(TransactionOptions.defaults(), work));
    }

    private static InboxMessage message(String id) {
        return InboxMessage.builder(id, "orders.accepted", new byte[] {1, 2, 3}, Instant.now())
            .key("order-1")
            .contentType("application/json")
            .headers(Collections.singletonMap("trace-id", "trace-1"))
            .correlationId("correlation-1")
            .causationId("causation-1")
            .build();
    }
}
