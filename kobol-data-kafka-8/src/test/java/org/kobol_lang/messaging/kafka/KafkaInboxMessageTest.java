package org.kobol_lang.messaging.kafka;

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

class KafkaInboxMessageTest {

    @Test
    void duplicateDeliveryRunsBusinessWorkOnceAndCommitsEachOffset() {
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
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaConsumer consumer = new KafkaConsumer(
            settings(),
            countingHandler,
            () -> fake,
            KafkaTestSupport.RecordingDeadLetter::new
        );

        try {
            consumer.start();
            fake.deliver(KafkaTestSupport.record("m-1", 0L));
            fake.deliver(KafkaTestSupport.record("m-1", 1L));

            KafkaTestSupport.await(
                () -> deliveries.get() == 2 && fake.committedOffset(KafkaTestSupport.PARTITION) == 2L,
                "Both duplicate deliveries must be acknowledged"
            );
            assertEquals(1, work.get());
            assertEquals(1L, count(dataSource, "kobol_inbox"));
            assertEquals(1L, count(dataSource, "ledger"));
        } finally {
            consumer.close();
        }
    }

    @Test
    void retryDecisionRollsBackBusinessRowsBeforeDeadLettering() {
        JdbcDataSource dataSource = dataSource();
        JdbcTransactionManager transactions = new JdbcTransactionManager(dataSource);
        JdbcOperations operations = new JdbcOperations();
        JdbcInboxStore inbox = new JdbcInboxStore();
        InboxMessageHandler inboxHandler = new InboxMessageHandler(
            transactions,
            inbox,
            (envelope, unitOfWork) -> {
                operations.update(unitOfWork, "INSERT INTO ledger (id) VALUES (?)", 1);
                return Acknowledgement.RETRY;
            }
        );
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        KafkaConsumer consumer = new KafkaConsumer(
            builder().maxAttempts(2).build(),
            inboxHandler,
            () -> fake,
            () -> deadLetters
        );

        try {
            consumer.start();
            fake.deliver(KafkaTestSupport.record("m-2", 0L));

            KafkaTestSupport.await(
                () -> deadLetters.count() == 1 && fake.committedOffset(KafkaTestSupport.PARTITION) == 1L,
                "Exhausted retries must dead-letter the record"
            );
            assertEquals(0L, count(dataSource, "kobol_inbox"));
            assertEquals(0L, count(dataSource, "ledger"));
        } finally {
            consumer.close();
        }
    }

    private static KafkaConsumerSettings settings() {
        return builder().build();
    }

    private static KafkaConsumerSettings.Builder builder() {
        return KafkaConsumerSettings.builder(
                KafkaTestSupport.connection(),
                KafkaTestSupport.topic(),
                KafkaTestSupport.GROUP
            )
            .pollTimeout(Duration.ofMillis(20L))
            .retryBackoff(Duration.ofMillis(5L))
            .commitTimeout(Duration.ofSeconds(2L))
            .shutdownTimeout(Duration.ofSeconds(2L))
            .maxAttempts(5)
            .maxConsecutiveFailures(3)
            .maxPollRecords(10);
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
