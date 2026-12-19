package org.kobol_lang.messaging.kafka;

import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessageHandler;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Real-broker contract tests.
 *
 * <p>Run only when {@code KOBOL_KAFKA_BOOTSTRAP_SERVERS} points at a broker.
 * CI starts an Apache Kafka 4.4 service for this test. The suite creates unique
 * topics and deletes them afterwards.
 */
class KafkaContractTest {
    private static final String ENV = "KOBOL_KAFKA_BOOTSTRAP_SERVERS";
    private static final Duration TIMEOUT = Duration.ofSeconds(30L);

    @Test
    void publishConsumeCommitsOffsetOnlyAfterAcknowledgement() throws Exception {
        String bootstrap = bootstrap();
        try (TestTopics topics = TestTopics.create(bootstrap, 1)) {
            String group = "kobol-contract-ack-" + UUID.randomUUID();
            List<String> consumed = Collections.synchronizedList(new ArrayList<String>());
            MessageHandler handler = message -> {
                consumed.add(message.getId());
                return Acknowledgement.ACK;
            };

            try (KafkaPublisher publisher = new KafkaPublisher(publisherSettings(bootstrap, topics));
                 KafkaConsumer consumer = new KafkaConsumer(consumerSettings(bootstrap, topics, group), handler)) {
                consumer.start();
                publisher.publish(envelope(topics.topic, "m-1"));

                await(() -> consumed.size() == 1, "Contract record must be consumed");
                await(
                    () -> topics.committedOffset(group, new TopicPartition(topics.topic, 0)) == 1L,
                    "Offset must commit after the handler acknowledged"
                );
                assertEquals(Collections.singletonList("m-1"), consumed);
            }
        }
    }

    @Test
    void retriedRecordMovesToDeadLetterWithOriginalMetadata() throws Exception {
        String bootstrap = bootstrap();
        try (TestTopics topics = TestTopics.create(bootstrap, 1)) {
            String group = "kobol-contract-retry-" + UUID.randomUUID();
            MessageHandler handler = message -> Acknowledgement.RETRY;
            MessageEnvelope message = envelope(topics.topic, "m-2");

            try (KafkaPublisher publisher = new KafkaPublisher(publisherSettings(bootstrap, topics));
                 KafkaConsumer consumer = new KafkaConsumer(
                     consumerSettings(bootstrap, topics, group, 2),
                     handler
                 )) {
                consumer.start();
                publisher.publish(message);

                ConsumerRecord<byte[], byte[]> dead = pollDeadLetter(bootstrap, topics.dlq);
                assertEquals("max-attempts", header(dead, KafkaHeaders.DLQ_REASON));
                assertEquals("2", header(dead, KafkaHeaders.DLQ_ATTEMPTS));
                assertEquals(topics.topic, header(dead, KafkaHeaders.DLQ_ORIGINAL_TOPIC));
                assertEquals("m-2", header(dead, KafkaHeaders.DLQ_MESSAGE_ID));
                await(
                    () -> topics.committedOffset(group, new TopicPartition(topics.topic, 0)) == 1L,
                    "Offset must commit after the dead-letter publish"
                );
            }
        }
    }

    @Test
    void rejectedRecordMovesToDeadLetter() throws Exception {
        String bootstrap = bootstrap();
        try (TestTopics topics = TestTopics.create(bootstrap, 1)) {
            String group = "kobol-contract-reject-" + UUID.randomUUID();
            MessageHandler handler = message -> Acknowledgement.REJECT;

            try (KafkaPublisher publisher = new KafkaPublisher(publisherSettings(bootstrap, topics));
                 KafkaConsumer consumer = new KafkaConsumer(consumerSettings(bootstrap, topics, group), handler)) {
                consumer.start();
                publisher.publish(envelope(topics.topic, "m-3"));

                ConsumerRecord<byte[], byte[]> dead = pollDeadLetter(bootstrap, topics.dlq);
                assertEquals("rejected", header(dead, KafkaHeaders.DLQ_REASON));
                await(
                    () -> topics.committedOffset(group, new TopicPartition(topics.topic, 0)) == 1L,
                    "Offset must commit after the dead-letter publish"
                );
            }
        }
    }

    @Test
    void sharedRoutingKeyKeepsPartitionOrder() throws Exception {
        String bootstrap = bootstrap();
        try (TestTopics topics = TestTopics.create(bootstrap, 1)) {
            String group = "kobol-contract-order-" + UUID.randomUUID();
            List<String> consumed = Collections.synchronizedList(new ArrayList<String>());
            MessageHandler handler = message -> {
                consumed.add(message.getId());
                return Acknowledgement.ACK;
            };

            try (KafkaPublisher publisher = new KafkaPublisher(publisherSettings(bootstrap, topics));
                 KafkaConsumer consumer = new KafkaConsumer(consumerSettings(bootstrap, topics, group), handler)) {
                consumer.start();
                List<String> expected = new ArrayList<String>();
                for (int index = 0; index < 10; index++) {
                    String id = "ordered-" + index;
                    expected.add(id);
                    publisher.publish(envelope(topics.topic, id));
                }

                await(() -> consumed.size() == 10, "All ordered records must be consumed");
                assertEquals(expected, consumed);
            }
        }
    }

    @Test
    void twoConsumersInOneGroupProcessEachRecordOnce() throws Exception {
        String bootstrap = bootstrap();
        try (TestTopics topics = TestTopics.create(bootstrap, 2)) {
            String group = "kobol-contract-group-" + UUID.randomUUID();
            Map<String, AtomicInteger> counts = new ConcurrentHashMap<String, AtomicInteger>();
            MessageHandler handler = message -> {
                counts.computeIfAbsent(message.getId(), key -> new AtomicInteger()).incrementAndGet();
                return Acknowledgement.ACK;
            };

            try (KafkaPublisher publisher = new KafkaPublisher(publisherSettings(bootstrap, topics));
                 KafkaConsumer first = new KafkaConsumer(consumerSettings(bootstrap, topics, group), handler);
                 KafkaConsumer second = new KafkaConsumer(consumerSettings(bootstrap, topics, group), handler)) {
                first.start();
                second.start();
                for (int index = 0; index < 20; index++) {
                    publisher.publish(envelope(topics.topic, "shared-" + index));
                }

                await(
                    () -> total(counts) == 20,
                    "Both group members together must process every record"
                );
                Thread.sleep(500L);
                assertEquals(20, counts.size());
                counts.forEach((id, count) -> assertEquals(1, count.get(), "Record must be processed once: " + id));
            }
        }
    }

    private static String bootstrap() {
        String value = System.getenv(ENV);
        assumeTrue(
            value != null && !value.trim().isEmpty(),
            "Set " + ENV + " to run Kafka contract tests"
        );
        return value.trim();
    }

    private static KafkaConnectionSettings connection(String bootstrap) {
        return KafkaConnectionSettings.builder(bootstrap)
            .clientId("kobol-contract")
            .build();
    }

    private static KafkaPublisherSettings publisherSettings(String bootstrap, TestTopics topics) {
        return KafkaPublisherSettings.builder(connection(bootstrap), topics.kafkaTopic())
            .deliveryTimeout(Duration.ofSeconds(15L))
            .closeTimeout(Duration.ofSeconds(10L))
            .linger(Duration.ZERO)
            .build();
    }

    private static KafkaConsumerSettings consumerSettings(String bootstrap, TestTopics topics, String group) {
        return consumerSettings(bootstrap, topics, group, 3);
    }

    private static KafkaConsumerSettings consumerSettings(
        String bootstrap,
        TestTopics topics,
        String group,
        int maxAttempts
    ) {
        return KafkaConsumerSettings.builder(connection(bootstrap), topics.kafkaTopic(), group)
            .autoOffsetReset("earliest")
            .pollTimeout(Duration.ofMillis(200L))
            .retryBackoff(Duration.ofMillis(200L))
            .commitTimeout(Duration.ofSeconds(10L))
            .shutdownTimeout(Duration.ofSeconds(15L))
            .maxAttempts(maxAttempts)
            .maxConsecutiveFailures(3)
            .maxPollRecords(100)
            .build();
    }

    private static MessageEnvelope envelope(String destination, String id) {
        return MessageEnvelope.builder(
                id,
                destination,
                ("payload-" + id).getBytes(StandardCharsets.UTF_8),
                Instant.parse("2026-12-08T09:30:00Z")
            )
            .routingKey("order-" + id)
            .contentType("application/json")
            .headers(Collections.singletonMap("tenant", "acme"))
            .correlationId("corr-" + id)
            .causationId("cause-" + id)
            .build();
    }

    private static ConsumerRecord<byte[], byte[]> pollDeadLetter(String bootstrap, String topic) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "kobol-contract-dlq-" + UUID.randomUUID());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        TopicPartition partition = new TopicPartition(topic, 0);
        try (org.apache.kafka.clients.consumer.KafkaConsumer<byte[], byte[]> consumer =
                 new org.apache.kafka.clients.consumer.KafkaConsumer<byte[], byte[]>(properties)) {
            consumer.assign(Collections.singletonList(partition));
            consumer.seekToBeginning(Collections.singletonList(partition));
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(200L))) {
                    return record;
                }
            }
        }
        fail("No dead-letter record appeared on " + topic);
        return null;
    }

    private static String header(ConsumerRecord<byte[], byte[]> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
            ? null
            : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static int total(Map<String, AtomicInteger> counts) {
        int total = 0;
        for (AtomicInteger count : counts.values()) {
            total += count.get();
        }
        return total;
    }

    private static void await(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (!condition.getAsBoolean()) {
            fail(description);
        }
    }

    /** Unique topics and one admin client for one contract test. */
    private static final class TestTopics implements AutoCloseable {
        private final String topic;
        private final String dlq;
        private final Admin admin;

        private TestTopics(String topic, String dlq, Admin admin) {
            this.topic = topic;
            this.dlq = dlq;
            this.admin = admin;
        }

        static TestTopics create(String bootstrap, int partitions) {
            String prefix = "kobol-contract-" + UUID.randomUUID().toString().replace("-", "");
            String topic = prefix + "-events";
            String dlq = topic + ".dlq";
            Admin admin = admin(bootstrap);
            waitForBroker(admin, bootstrap);
            try {
                admin.createTopics(Arrays.asList(
                    new NewTopic(topic, partitions, (short) 1),
                    new NewTopic(dlq, 1, (short) 1)
                )).all().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (Exception failure) {
                admin.close();
                throw new AssertionError("Could not create contract topics", failure);
            }
            return new TestTopics(topic, dlq, admin);
        }

        KafkaTopic kafkaTopic() {
            return KafkaTopic.builder(topic).deadLetterName(dlq).build();
        }

        long committedOffset(String group, TopicPartition partition) {
            try {
                Map<TopicPartition, OffsetAndMetadata> offsets = admin
                    .listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata()
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                OffsetAndMetadata offset = offsets.get(partition);
                return offset == null ? -1L : offset.offset();
            } catch (Exception failure) {
                throw new AssertionError("Could not read committed offsets", failure);
            }
        }

        @Override
        public void close() {
            try {
                admin.deleteTopics(Arrays.asList(topic, dlq))
                    .all()
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (Exception ignored) {
                // Cleanup is best effort; unique names keep the next run clean.
            } finally {
                admin.close();
            }
        }

        private static Admin admin(String bootstrap) {
            Properties properties = new Properties();
            properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
            properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
            return Admin.create(properties);
        }

        private static void waitForBroker(Admin admin, String bootstrap) {
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (System.nanoTime() < deadline) {
                try {
                    admin.describeCluster().clusterId().get(3L, TimeUnit.SECONDS);
                    return;
                } catch (Exception ignored) {
                    try {
                        Thread.sleep(500L);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
            admin.close();
            throw new AssertionError("Kafka broker is not reachable at " + bootstrap);
        }
    }
}
