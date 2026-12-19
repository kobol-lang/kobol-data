package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.OutboxDispatcher;
import org.kobol_lang.data.OutboxMessage;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionWork;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcOutboxRelayTest {
    private static final String OUTBOX = "kobol_outbox";

    private JdbcDataSource dataSource;
    private JdbcTransactionManager transactions;

    @BeforeEach
    void setUp() {
        dataSource = TestDatabase.dataSource();
        TestDatabase.createOutboxSchema(dataSource, OUTBOX);
        transactions = new JdbcTransactionManager(dataSource);
    }

    @Test
    void crashBeforeCommitPublishesNoEvent() {
        JdbcOutboxStore store = new JdbcOutboxStore();
        List<String> delivered = new CopyOnWriteArrayList<String>();

        try (JdbcOutboxRelay relay = relay(store, message -> delivered.add(message.getId()))) {
            assertThrows(IllegalStateException.class, () ->
                transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                    store.append(unitOfWork, message("m-1"));
                    throw new IllegalStateException("crash before commit");
                })
            );

            assertEquals(0, relay.relayOnce());
            assertTrue(delivered.isEmpty());
        }
    }

    @Test
    void crashAfterCommitPublishesAfterRestartAndLeaseExpiry() throws Exception {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1");

        List<org.kobol_lang.data.OutboxLease> abandoned = transactions.execute(
            TransactionOptions.defaults(),
            unitOfWork -> store.lease(unitOfWork, 10, Duration.ofMillis(100L))
        );
        assertEquals(1, abandoned.size());

        Thread.sleep(200L);

        List<String> delivered = new CopyOnWriteArrayList<String>();
        OutboxRelaySettings settings = OutboxRelaySettings.builder()
            .batchSize(10)
            .leaseDuration(Duration.ofMillis(100L))
            .heartbeatInterval(Duration.ofMillis(50L))
            .pollInterval(Duration.ofMillis(10L))
            .build();

        try (JdbcOutboxRelay relay = new JdbcOutboxRelay(
            transactions,
            store,
            message -> delivered.add(message.getId()),
            settings
        )) {
            assertEquals(1, relay.relayOnce());
        }

        assertEquals(Collections.singletonList("m-1"), delivered);
        assertEquals("COMPLETED", status("m-1"));
    }

    @Test
    void successfulDeliveryCompletesAndIsNotLeasedAgain() {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1");
        List<String> delivered = new CopyOnWriteArrayList<String>();

        try (JdbcOutboxRelay relay = relay(store, message -> delivered.add(message.getId()))) {
            assertEquals(1, relay.relayOnce());
            assertEquals(0, relay.relayOnce());
        }

        assertEquals(Collections.singletonList("m-1"), delivered);
        assertEquals("COMPLETED", status("m-1"));
    }

    @Test
    void retryableFailureRetriesThenDeadLettersAndReplays() throws Exception {
        JdbcOutboxStore store = new JdbcOutboxStore(
            OutboxStoreSettings.builder()
                .maxAttempts(2)
                .retryDelay(Duration.ofMillis(5L))
                .maxRetryDelay(Duration.ofMillis(5L))
                .build()
        );
        append(store, "m-1");
        AtomicBoolean fail = new AtomicBoolean(true);
        List<String> delivered = new CopyOnWriteArrayList<String>();
        OutboxDispatcher dispatcher = message -> {
            if (fail.get()) {
                throw new DataAccessException(
                    "Broker unavailable",
                    "publish",
                    "jdbc",
                    ErrorCategory.RETRYABLE,
                    "Retry after a bounded delay.",
                    null
                );
            }
            delivered.add(message.getId());
        };

        try (JdbcOutboxRelay relay = relay(store, dispatcher)) {
            assertEquals(1, relay.relayOnce());
            assertEquals("PENDING", status("m-1"));

            Thread.sleep(15L);
            assertEquals(1, relay.relayOnce());
            assertEquals("DEAD_LETTER", status("m-1"));

            assertEquals(0, relay.relayOnce());
            assertTrue(delivered.isEmpty());

            assertTrue(result(unitOfWork -> store.replay(unitOfWork, "m-1")));
            fail.set(false);
            assertEquals(1, relay.relayOnce());
        }

        assertEquals(Collections.singletonList("m-1"), delivered);
        assertEquals("COMPLETED", status("m-1"));
    }

    @Test
    void terminalFailureDeadLettersImmediately() {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1");

        try (JdbcOutboxRelay relay = relay(store, message -> {
            throw new DataAccessException(
                "Message rejected",
                "publish",
                "jdbc",
                ErrorCategory.TERMINAL,
                "Fix the message before replaying it.",
                null
            );
        })) {
            assertEquals(1, relay.relayOnce());
        }

        assertEquals("DEAD_LETTER", status("m-1"));
    }

    @Test
    void slowDeliveryHeartbeatPreventsAnotherRelayFromStealingTheLease() throws Exception {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1");
        OutboxRelaySettings settings = OutboxRelaySettings.builder()
            .batchSize(1)
            .leaseDuration(Duration.ofMillis(200L))
            .heartbeatInterval(Duration.ofMillis(50L))
            .pollInterval(Duration.ofMillis(10L))
            .build();
        CountDownLatch deliveryStarted = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<String>();
        List<String> stolen = new CopyOnWriteArrayList<String>();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (JdbcOutboxRelay first = new JdbcOutboxRelay(
                transactions,
                store,
                message -> {
                    deliveryStarted.countDown();
                    Thread.sleep(500L);
                    delivered.add(message.getId());
                },
                settings
            );
            JdbcOutboxRelay second = new JdbcOutboxRelay(
                transactions,
                store,
                message -> stolen.add(message.getId()),
                settings
            )) {
            Future<Integer> running = executor.submit(first::relayOnce);
            assertTrue(deliveryStarted.await(2L, TimeUnit.SECONDS), "Delivery did not start");
            assertEquals(0, second.relayOnce(), "An active lease must not be stolen");
            assertEquals(Integer.valueOf(1), running.get(2L, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }

        assertTrue(stolen.isEmpty());
        assertEquals(Collections.singletonList("m-1"), delivered);
        assertEquals("COMPLETED", status("m-1"));
    }

    @Test
    void backgroundLoopDeliversAndStops() throws Exception {
        JdbcOutboxStore store = new JdbcOutboxStore();
        append(store, "m-1");
        CountDownLatch delivered = new CountDownLatch(1);
        OutboxRelaySettings settings = OutboxRelaySettings.builder()
            .pollInterval(Duration.ofMillis(10L))
            .build();

        try (JdbcOutboxRelay relay = new JdbcOutboxRelay(
            transactions,
            store,
            message -> delivered.countDown(),
            settings
        )) {
            relay.start();
            assertTrue(delivered.await(2L, TimeUnit.SECONDS), "Relay loop did not deliver");
        }

        assertEquals("COMPLETED", status("m-1"));
    }

    private boolean result(TransactionWork<Boolean> work) {
        return Boolean.TRUE.equals(transactions.execute(TransactionOptions.defaults(), work));
    }

    private JdbcOutboxRelay relay(JdbcOutboxStore store, OutboxDispatcher dispatcher) {
        return new JdbcOutboxRelay(
            transactions,
            store,
            dispatcher,
            OutboxRelaySettings.builder()
                .batchSize(10)
                .leaseDuration(Duration.ofSeconds(5L))
                .heartbeatInterval(Duration.ofSeconds(1L))
                .pollInterval(Duration.ofMillis(10L))
                .build()
        );
    }

    private void append(JdbcOutboxStore store, String id) {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            store.append(unitOfWork, message(id));
            return null;
        });
    }

    private String status(String id) {
        return TestDatabase.column(
            dataSource,
            "SELECT status FROM " + OUTBOX + " WHERE message_id = '" + id + "'",
            "status"
        );
    }

    private static OutboxMessage message(String id) {
        return OutboxMessage.builder(id, "orders.accepted", new byte[] {1, 2, 3}, Instant.now())
            .key("order-1")
            .contentType("application/json")
            .headers(Collections.singletonMap("trace-id", "trace-1"))
            .correlationId("correlation-1")
            .causationId("causation-1")
            .aggregate("Order", "order-1", 2L)
            .build();
    }
}
