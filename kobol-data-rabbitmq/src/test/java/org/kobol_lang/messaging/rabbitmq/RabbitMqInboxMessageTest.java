package org.kobol_lang.messaging.rabbitmq;

import com.github.fridujo.rabbitmq.mock.MockConnectionFactory;
import org.kobol_lang.data.jdbc.JdbcInboxStore;
import org.kobol_lang.data.jdbc.JdbcOperations;
import org.kobol_lang.data.jdbc.JdbcTransactionManager;
import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.InboxMessageHandler;
import org.kobol_lang.messaging.MessageHandler;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RabbitMqInboxMessageTest {

    @Test
    void duplicateDeliveryCommitsBusinessWorkOnceAndAcksBothDeliveries() {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqTopology topology = RabbitMqTestSupport.topology(Duration.ofSeconds(60L), 5);
        RabbitMqSettings settings = RabbitMqTestSupport.settings(topology);
        JdbcDataSource dataSource = dataSource();
        JdbcTransactionManager transactions = new JdbcTransactionManager(dataSource);
        JdbcOperations operations = new JdbcOperations();
        JdbcInboxStore inbox = new JdbcInboxStore();
        AtomicInteger work = new AtomicInteger();
        AtomicInteger deliveries = new AtomicInteger();
        InboxMessageHandler inboxHandler = new InboxMessageHandler(
            transactions,
            inbox,
            (envelope, unitOfWork) -> {
                work.incrementAndGet();
                operations.update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                return Acknowledgement.ACK;
            }
        );
        MessageHandler countingHandler = message -> {
            deliveries.incrementAndGet();
            return inboxHandler.handle(message);
        };

        RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
        RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, countingHandler);
        try {
            consumer.start();
            publisher.publish(RabbitMqTestSupport.envelope("m-1"));
            publisher.publish(RabbitMqTestSupport.envelope("m-1"));

            RabbitMqTestSupport.await(
                () -> deliveries.get() == 2
                    && RabbitMqTestSupport.messageCount(factory, RabbitMqTestSupport.QUEUE) == 0L,
                "Both deliveries must be handled and acknowledged"
            );
            assertEquals(1, work.get());
            assertEquals(1L, count(dataSource, "kobol_inbox"));
            assertEquals(1L, count(dataSource, "ledger"));
        } finally {
            consumer.close();
            publisher.close();
        }
    }

    @Test
    void retryDecisionRollsBackInboxAndBusinessRows() {
        MockConnectionFactory factory = RabbitMqTestSupport.factory();
        RabbitMqTopology topology = RabbitMqTestSupport.topology(Duration.ofSeconds(60L), 5);
        RabbitMqSettings settings = RabbitMqTestSupport.settings(topology);
        JdbcDataSource dataSource = dataSource();
        JdbcTransactionManager transactions = new JdbcTransactionManager(dataSource);
        JdbcOperations operations = new JdbcOperations();
        JdbcInboxStore inbox = new JdbcInboxStore();
        AtomicInteger deliveries = new AtomicInteger();
        InboxMessageHandler inboxHandler = new InboxMessageHandler(
            transactions,
            inbox,
            (envelope, unitOfWork) -> {
                operations.update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                return Acknowledgement.RETRY;
            }
        );
        MessageHandler handler = message -> {
            deliveries.incrementAndGet();
            return inboxHandler.handle(message);
        };

        RabbitMqPublisher publisher = new RabbitMqPublisher(settings, factory);
        RabbitMqConsumer consumer = RabbitMqTestSupport.consumer(settings, factory, handler);
        try {
            consumer.start();
            publisher.publish(RabbitMqTestSupport.envelope("m-2"));

            RabbitMqTestSupport.await(
                () -> deliveries.get() == 1
                    && RabbitMqTestSupport.messageCount(factory, topology.getRetryQueue()) == 1L,
                "Retry decision must move the message to the retry queue"
            );
            assertEquals(0L, count(dataSource, "kobol_inbox"));
            assertEquals(0L, count(dataSource, "ledger"));
        } finally {
            consumer.close();
            publisher.close();
        }
    }

    private static JdbcDataSource dataSource() {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL");
        dataSource.setUser("sa");
        dataSource.setPassword("");
        execute(
            dataSource,
            "CREATE TABLE kobol_inbox ("
                + "message_id VARCHAR(128) PRIMARY KEY,"
                + "destination VARCHAR(255) NOT NULL,"
                + "partition_key VARCHAR(255),"
                + "payload BYTEA NOT NULL,"
                + "content_type VARCHAR(255) NOT NULL,"
                + "headers TEXT NOT NULL,"
                + "received_at BIGINT NOT NULL,"
                + "processed_at BIGINT"
                + ")"
        );
        execute(dataSource, "CREATE TABLE ledger (id INT PRIMARY KEY)");
        return dataSource;
    }

    private static void execute(JdbcDataSource dataSource, String sql) {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException failure) {
            throw new IllegalStateException("Fixture SQL failed: " + sql, failure);
        }
    }

    private static long count(JdbcDataSource dataSource, String table) {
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
