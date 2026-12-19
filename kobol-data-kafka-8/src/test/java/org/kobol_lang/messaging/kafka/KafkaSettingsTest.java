package org.kobol_lang.messaging.kafka;

import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaSettingsTest {

    @Test
    void producerEnablesIdempotenceAndAllAcknowledgements() {
        Map<String, Object> properties = KafkaTestSupport.publisherSettings().toProducerProperties();

        assertEquals("true", properties.get("enable.idempotence"));
        assertEquals("all", properties.get("acks"));
        assertEquals("5", properties.get("max.in.flight.requests.per.connection"));
        assertEquals(Integer.toString(Integer.MAX_VALUE), properties.get("retries"));
        assertEquals("localhost:9092", properties.get("bootstrap.servers"));
    }

    @Test
    void consumerDisablesAutoCommitAndUsesCooperativeAssignment() {
        Map<String, Object> properties = KafkaTestSupport.consumerSettings().toConsumerProperties();

        assertEquals("false", properties.get("enable.auto.commit"));
        assertEquals("earliest", properties.get("auto.offset.reset"));
        assertEquals("read_committed", properties.get("isolation.level"));
        assertEquals("10", properties.get("max.poll.records"));
        assertEquals(CooperativeStickyAssignor.class.getName(), properties.get("partition.assignment.strategy"));
    }

    @Test
    void managedOverrideIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> KafkaConnectionSettings.builder("localhost:9092")
            .overrides(Collections.singletonMap("enable.idempotence", "false"))
            .build());
        assertThrows(IllegalArgumentException.class, () -> KafkaConnectionSettings.builder("localhost:9092")
            .overrides(Collections.singletonMap("enable.auto.commit", "true"))
            .build());
    }

    @Test
    void securityOverrideIsAccepted() {
        KafkaConnectionSettings settings = KafkaConnectionSettings.builder("broker:9093")
            .overrides(Collections.singletonMap("security.protocol", "SSL"))
            .build();

        assertEquals("SSL", settings.baseProperties().get("security.protocol"));
    }

    @Test
    void invalidTopicIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> KafkaTopic.builder("orders created").build());
        assertThrows(IllegalArgumentException.class, () -> KafkaTopic.builder(".").build());
        assertThrows(IllegalArgumentException.class, () -> KafkaTopic.builder("orders")
            .deadLetterName("orders")
            .build());
    }

    @Test
    void boundsAreValidated() {
        assertThrows(IllegalArgumentException.class, () -> KafkaConsumerSettings
            .builder(KafkaTestSupport.connection(), KafkaTestSupport.topic(), "g")
            .maxAttempts(0)
            .build());
        assertThrows(IllegalArgumentException.class, () -> KafkaConsumerSettings
            .builder(KafkaTestSupport.connection(), KafkaTestSupport.topic(), "g")
            .isolationLevel("read_anything")
            .build());
        assertThrows(IllegalArgumentException.class, () -> KafkaPublisherSettings
            .builder(KafkaTestSupport.connection(), KafkaTestSupport.topic())
            .deliveryTimeout(Duration.ZERO)
            .build());
        assertThrows(IllegalArgumentException.class, () -> KafkaConsumerSettings
            .builder(KafkaTestSupport.connection(), KafkaTestSupport.topic(), " ")
            .build());
    }

    @Test
    void transactionalProducerAddsTransactionalId() {
        Map<String, Object> properties = KafkaTestSupport
            .transactionalPublisherSettings("orders-tx")
            .toProducerProperties();

        assertEquals("orders-tx", properties.get("transactional.id"));
        assertFalse(properties.containsKey("group.id"));
        assertTrue(properties.get("delivery.timeout.ms") instanceof String);
    }

    @Test
    void lingerMustBeLessThanDeliveryTimeout() {
        assertThrows(IllegalArgumentException.class, () -> KafkaPublisherSettings
            .builder(KafkaTestSupport.connection(), KafkaTestSupport.topic())
            .deliveryTimeout(Duration.ofSeconds(1L))
            .linger(Duration.ofSeconds(1L))
            .build());
    }
}
