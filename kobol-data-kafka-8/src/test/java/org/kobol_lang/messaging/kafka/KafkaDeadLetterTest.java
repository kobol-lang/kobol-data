package org.kobol_lang.messaging.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaDeadLetterTest {

    @Test
    void deadLetterPreservesOriginalMetadata() {
        MockProducer<byte[], byte[]> producer = new MockProducer<byte[], byte[]>(
            true,
            null,
            new ByteArraySerializer(),
            new ByteArraySerializer()
        );
        KafkaDeadLetterPublisher publisher = new KafkaDeadLetterPublisher(
            producer,
            "orders.created.dlq",
            Duration.ofSeconds(2L)
        );
        ConsumerRecord<byte[], byte[]> record = KafkaTestSupport.record("m-1", 41L);

        publisher.deadLetter(record, 3, "max-attempts", new IllegalStateException("boom"));

        ProducerRecord<byte[], byte[]> dead = producer.history().get(0);
        assertEquals("orders.created.dlq", dead.topic());
        assertArrayEquals(record.key(), dead.key());
        assertArrayEquals(record.value(), dead.value());
        assertEquals(KafkaTestSupport.TOPIC, value(dead.headers().lastHeader(KafkaHeaders.DLQ_ORIGINAL_TOPIC)));
        assertEquals("41", value(dead.headers().lastHeader(KafkaHeaders.DLQ_ORIGINAL_OFFSET)));
        assertEquals("3", value(dead.headers().lastHeader(KafkaHeaders.DLQ_ATTEMPTS)));
        assertEquals("max-attempts", value(dead.headers().lastHeader(KafkaHeaders.DLQ_REASON)));
        assertEquals(
            IllegalStateException.class.getName(),
            value(dead.headers().lastHeader(KafkaHeaders.DLQ_ERROR))
        );
    }

    @Test
    void deadLetterAfterCloseIsRejected() {
        MockProducer<byte[], byte[]> producer = new MockProducer<byte[], byte[]>(
            true,
            null,
            new ByteArraySerializer(),
            new ByteArraySerializer()
        );
        KafkaDeadLetterPublisher publisher = new KafkaDeadLetterPublisher(
            producer,
            "orders.created.dlq",
            Duration.ofSeconds(2L)
        );
        publisher.close();

        assertTrue(producer.closed());
        org.kobol_lang.messaging.MessagingException failure = assertThrows(
            org.kobol_lang.messaging.MessagingException.class,
            () -> publisher.deadLetter(KafkaTestSupport.record("m-1", 0L), 1, "rejected", null)
        );
        assertEquals("dead-letter", failure.getOperation());
    }

    private static String value(Header header) {
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
