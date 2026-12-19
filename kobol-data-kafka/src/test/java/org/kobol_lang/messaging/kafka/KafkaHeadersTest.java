package org.kobol_lang.messaging.kafka;

import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessageHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaHeadersTest {

    @Test
    void roundTripPreservesEnvelopeAndUsesRoutingKeyAsRecordKey() {
        MessageEnvelope original = KafkaTestSupport.envelope("m-1");
        ProducerRecord<byte[], byte[]> record = KafkaHeaders.toRecord(KafkaTestSupport.TOPIC, original, 2);

        assertEquals(KafkaTestSupport.TOPIC, record.topic());
        assertArrayEquals("order-m-1".getBytes(StandardCharsets.UTF_8), record.key());
        assertArrayEquals(original.getPayload(), record.value());
        assertEquals("m-1", value(record.headers().lastHeader(MessageHeaders.MESSAGE_ID)));
        assertEquals("2", value(record.headers().lastHeader(MessageHeaders.ATTEMPTS)));
        assertEquals("application/json", value(record.headers().lastHeader(KafkaHeaders.CONTENT_TYPE)));
        assertEquals("corr-m-1", value(record.headers().lastHeader(MessageHeaders.CORRELATION_ID)));

        MessageEnvelope decoded = KafkaHeaders.from(consumerRecord(record, 7L));
        assertEquals(original.getId(), decoded.getId());
        assertEquals(original.getDestination(), decoded.getDestination());
        assertEquals(original.getRoutingKey(), decoded.getRoutingKey());
        assertEquals(original.getContentType(), decoded.getContentType());
        assertEquals(original.getOccurredAt(), decoded.getOccurredAt());
        assertEquals(original.getCorrelationId(), decoded.getCorrelationId());
        assertEquals(original.getCausationId(), decoded.getCausationId());
        assertEquals("acme", decoded.getHeaders().get("tenant"));
        assertArrayEquals(original.getPayload(), decoded.getPayload());
    }

    @Test
    void missingMessageIdIsAConsumerError() {
        ConsumerRecord<byte[], byte[]> record = KafkaTestSupport.recordWithoutId(3L);

        assertNull(KafkaHeaders.messageId(record));
        assertThrows(IllegalArgumentException.class, () -> KafkaHeaders.from(record));
    }

    @Test
    void attemptsDefaultsToZeroAndIgnoresGarbage() {
        ConsumerRecord<byte[], byte[]> record = KafkaTestSupport.record("m-2", 0L);
        assertEquals(0, KafkaHeaders.attempts(record));

        record.headers().remove(MessageHeaders.ATTEMPTS);
        record.headers().add(MessageHeaders.ATTEMPTS, "not-a-number".getBytes(StandardCharsets.UTF_8));
        assertEquals(0, KafkaHeaders.attempts(record));

        record.headers().remove(MessageHeaders.ATTEMPTS);
        record.headers().add(MessageHeaders.ATTEMPTS, "4".getBytes(StandardCharsets.UTF_8));
        assertEquals(4, KafkaHeaders.attempts(record));
    }

    @Test
    void deadLetterHeadersKeepOriginalMetadataAndFailureClass() {
        ConsumerRecord<byte[], byte[]> original = KafkaTestSupport.record("m-3", 41L);
        original.headers().add("trace", "abc".getBytes(StandardCharsets.UTF_8));

        org.apache.kafka.common.header.internals.RecordHeaders headers = KafkaHeaders.deadLetterHeaders(
            original,
            3,
            "max-attempts",
            new IllegalStateException("boom")
        );

        assertEquals(KafkaTestSupport.TOPIC, value(headers.lastHeader(KafkaHeaders.DLQ_ORIGINAL_TOPIC)));
        assertEquals("0", value(headers.lastHeader(KafkaHeaders.DLQ_ORIGINAL_PARTITION)));
        assertEquals("41", value(headers.lastHeader(KafkaHeaders.DLQ_ORIGINAL_OFFSET)));
        assertEquals("m-3", value(headers.lastHeader(KafkaHeaders.DLQ_MESSAGE_ID)));
        assertEquals("3", value(headers.lastHeader(KafkaHeaders.DLQ_ATTEMPTS)));
        assertEquals("max-attempts", value(headers.lastHeader(KafkaHeaders.DLQ_REASON)));
        assertEquals(IllegalStateException.class.getName(), value(headers.lastHeader(KafkaHeaders.DLQ_ERROR)));
        assertEquals("abc", value(headers.lastHeader("trace")));
        assertTrue(headers.lastHeader(KafkaHeaders.DLQ_ORIGINAL_KEY) != null);
    }

    private static ConsumerRecord<byte[], byte[]> consumerRecord(
        ProducerRecord<byte[], byte[]> record,
        long offset
    ) {
        return new ConsumerRecord<byte[], byte[]>(
            record.topic(),
            0,
            offset,
            0L,
            org.apache.kafka.common.record.TimestampType.CREATE_TIME,
            -1,
            -1,
            record.key(),
            record.value(),
            record.headers(),
            java.util.Optional.empty()
        );
    }

    private static String value(Header header) {
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
