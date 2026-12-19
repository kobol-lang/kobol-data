package org.kobol_lang.messaging.kafka;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessagingException;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaPublisherTest {

    @Test
    void publishSendsRecordKeyedByRoutingKey() {
        MockProducer<byte[], byte[]> producer = producer();
        KafkaPublisher publisher = new KafkaPublisher(KafkaTestSupport.publisherSettings(), producer);

        publisher.publish(KafkaTestSupport.envelope("m-1"));

        List<ProducerRecord<byte[], byte[]>> history = producer.history();
        assertEquals(1, history.size());
        ProducerRecord<byte[], byte[]> record = history.get(0);
        assertEquals(KafkaTestSupport.TOPIC, record.topic());
        assertArrayEquals("order-m-1".getBytes(StandardCharsets.UTF_8), record.key());
        assertArrayEquals("payload-m-1".getBytes(StandardCharsets.UTF_8), record.value());
        assertFalse(publisher.isClosed());
    }

    @Test
    void transactionalBatchCommitsAllRecordsAtOnce() {
        MockProducer<byte[], byte[]> producer = producer();
        KafkaPublisher publisher = new KafkaPublisher(
            KafkaTestSupport.transactionalPublisherSettings("orders-tx"),
            producer
        );

        publisher.publishAll(Arrays.asList(
            KafkaTestSupport.envelope("m-1"),
            KafkaTestSupport.envelope("m-2")
        ));

        assertTrue(producer.transactionInitialized());
        assertTrue(producer.transactionCommitted());
        assertEquals(1L, producer.commitCount());
        assertEquals(2, producer.history().size());
    }

    @Test
    void transactionalPublishAbortsOnSendFailure() {
        MockProducer<byte[], byte[]> producer = producer();
        KafkaPublisher publisher = new KafkaPublisher(
            KafkaTestSupport.transactionalPublisherSettings("orders-tx"),
            producer
        );
        producer.sendException = new TimeoutException("broker unavailable");

        MessagingException failure = assertThrows(
            MessagingException.class,
            () -> publisher.publish(KafkaTestSupport.envelope("m-1"))
        );

        assertEquals(ErrorCategory.RETRYABLE, failure.getCategory());
        assertEquals("publish", failure.getOperation());
        assertTrue(producer.transactionAborted());
        assertTrue(producer.history().isEmpty());
    }

    @Test
    void closedPublisherRejectsFurtherPublishesWithTerminalError() {
        MockProducer<byte[], byte[]> producer = producer();
        KafkaPublisher publisher = new KafkaPublisher(KafkaTestSupport.publisherSettings(), producer);

        publisher.close();
        publisher.close();

        assertTrue(publisher.isClosed());
        assertTrue(producer.closed());
        MessagingException failure = assertThrows(
            MessagingException.class,
            () -> publisher.publish(KafkaTestSupport.envelope("m-1"))
        );
        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
    }

    @Test
    void publishFailureDoesNotLeakPayloadIntoDiagnostic() {
        MockProducer<byte[], byte[]> producer = producer();
        KafkaPublisher publisher = new KafkaPublisher(KafkaTestSupport.publisherSettings(), producer);
        producer.sendException = new TimeoutException("broker unavailable");

        MessagingException failure = assertThrows(
            MessagingException.class,
            () -> publisher.publish(KafkaTestSupport.envelope("m-1"))
        );

        assertFalse(failure.getMessage().contains("payload-m-1"));
        assertEquals(ErrorCategory.RETRYABLE, failure.getCategory());
        assertEquals("kafka", failure.getResource());
    }

    @Test
    void emptyBatchIsANoOp() {
        MockProducer<byte[], byte[]> producer = producer();
        KafkaPublisher publisher = new KafkaPublisher(
            KafkaTestSupport.transactionalPublisherSettings("orders-tx"),
            producer
        );

        publisher.publishAll(java.util.Collections.<MessageEnvelope>emptyList());

        assertFalse(producer.transactionInitialized());
        assertTrue(producer.history().isEmpty());
    }

    private static MockProducer<byte[], byte[]> producer() {
        return new MockProducer<byte[], byte[]>(
            true,
            null,
            new ByteArraySerializer(),
            new ByteArraySerializer()
        );
    }
}
