package org.kobol_lang.messaging;

import org.kobol_lang.data.jdbc.JdbcInboxStore;
import org.kobol_lang.data.jdbc.JdbcOperations;
import org.kobol_lang.data.jdbc.JdbcTransactionManager;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class InboxMessageHandlerTest {
    private static final String INBOX = "kobol_inbox";

    private JdbcDataSource dataSource;
    private JdbcTransactionManager transactions;
    private JdbcInboxStore inbox;
    private JdbcOperations operations;

    @BeforeEach
    void setUp() {
        dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL");
        dataSource.setUser("sa");
        dataSource.setPassword("");
        execute("CREATE TABLE " + INBOX + " ("
            + "message_id VARCHAR(128) PRIMARY KEY,"
            + "destination VARCHAR(255) NOT NULL,"
            + "partition_key VARCHAR(255),"
            + "payload BYTEA NOT NULL,"
            + "content_type VARCHAR(255) NOT NULL,"
            + "headers TEXT NOT NULL,"
            + "received_at BIGINT NOT NULL,"
            + "processed_at BIGINT"
            + ")");
        execute("CREATE TABLE ledger (id INT PRIMARY KEY)");
        transactions = new JdbcTransactionManager(dataSource);
        inbox = new JdbcInboxStore();
        operations = new JdbcOperations();
    }

    @Test
    void acknowledgesOnlyAfterBusinessWorkCommits() {
        AtomicInteger work = new AtomicInteger();
        InboxMessageHandler handler = new InboxMessageHandler(
            transactions,
            inbox,
            (message, unitOfWork) -> {
                work.incrementAndGet();
                operations.update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                assertEquals(0L, count(INBOX));
                return Acknowledgement.ACK;
            }
        );

        assertEquals(Acknowledgement.ACK, handler.handle(message("m-1")));

        assertEquals(1, work.get());
        assertEquals(1L, count(INBOX));
        assertEquals(1L, count("ledger"));
    }

    @Test
    void duplicateMessageIsAcknowledgedWithoutRunningWork() {
        AtomicInteger work = new AtomicInteger();
        InboxMessageHandler handler = new InboxMessageHandler(
            transactions,
            inbox,
            (message, unitOfWork) -> {
                work.incrementAndGet();
                operations.update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                return Acknowledgement.ACK;
            }
        );

        assertEquals(Acknowledgement.ACK, handler.handle(message("m-1")));
        assertEquals(Acknowledgement.ACK, handler.handle(message("m-1")));

        assertEquals(1, work.get());
        assertEquals(1L, count(INBOX));
        assertEquals(1L, count("ledger"));
    }

    @Test
    void retryRollsBackInboxAndBusinessRows() {
        InboxMessageHandler handler = new InboxMessageHandler(
            transactions,
            inbox,
            (message, unitOfWork) -> {
                operations.update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                return Acknowledgement.RETRY;
            }
        );

        assertEquals(Acknowledgement.RETRY, handler.handle(message("m-1")));
        assertEquals(0L, count(INBOX));
        assertEquals(0L, count("ledger"));
    }

    @Test
    void rejectRollsBackInboxAndBusinessRows() {
        InboxMessageHandler handler = new InboxMessageHandler(
            transactions,
            inbox,
            (message, unitOfWork) -> {
                operations.update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                return Acknowledgement.REJECT;
            }
        );

        assertEquals(Acknowledgement.REJECT, handler.handle(message("m-1")));
        assertEquals(0L, count(INBOX));
        assertEquals(0L, count("ledger"));
    }

    @Test
    void handlerFailureRollsBackAndPropagates() {
        InboxMessageHandler handler = new InboxMessageHandler(
            transactions,
            inbox,
            (message, unitOfWork) -> {
                operations.update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                throw new IllegalStateException("business failed");
            }
        );

        assertThrows(IllegalStateException.class, () -> handler.handle(message("m-1")));
        assertEquals(0L, count(INBOX));
        assertEquals(0L, count("ledger"));
    }

    @Test
    void rejectsNullMessage() {
        InboxMessageHandler handler = new InboxMessageHandler(
            transactions,
            inbox,
            (message, unitOfWork) -> Acknowledgement.ACK
        );
        assertThrows(NullPointerException.class, () -> handler.handle(null));
    }

    private MessageEnvelope message(String id) {
        return MessageEnvelope.builder(id, "orders", new byte[] {1, 2, 3}, Instant.EPOCH)
            .routingKey("order-1")
            .build();
    }

    private void execute(String sql) {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException failure) {
            throw new IllegalStateException("Fixture SQL failed: " + sql, failure);
        }
    }

    private long count(String table) {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) FROM " + table)) {
            resultSet.next();
            return resultSet.getLong(1);
        } catch (SQLException failure) {
            throw new IllegalStateException("Fixture count failed for " + table, failure);
        }
    }
}
