package org.kobol_lang.messaging.rabbitmq;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.messaging.MessagingException;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RabbitMqSettingsTest {

    @Test
    void topologyDerivesDeadLetterAndRetryNames() {
        RabbitMqTopology topology = RabbitMqTopology.builder("orders", "orders.ex", "created").build();

        assertEquals("orders.ex.dlx", topology.getDeadLetterExchange());
        assertEquals("orders.dlq", topology.getDeadLetterQueue());
        assertEquals("orders.dead", topology.getDeadLetterRoutingKey());
        assertEquals("orders.retry", topology.getRetryQueue());
        assertEquals(Duration.ofSeconds(30L), topology.getRetryDelay());
        assertEquals(5, topology.getMaxAttempts());
    }

    @Test
    void topologyRejectsInvalidNamesAndLimits() {
        assertThrows(IllegalArgumentException.class, () ->
            RabbitMqTopology.builder("", "ex", "key").build()
        );
        assertThrows(IllegalArgumentException.class, () ->
            RabbitMqTopology.builder("queue", "ex", "key").maxAttempts(-1).build()
        );
        assertThrows(IllegalArgumentException.class, () ->
            RabbitMqTopology.builder("queue", "ex", "key").retryDelay(Duration.ZERO).build()
        );
    }

    @Test
    void settingsApplyBoundedDefaults() {
        RabbitMqSettings settings = RabbitMqSettings.defaults(
            RabbitMqTopology.builder("orders", "orders.ex", "created").build()
        );

        assertEquals(50, settings.getPrefetch());
        assertEquals(4, settings.getConcurrency());
        assertEquals(Duration.ofSeconds(10L), settings.getConfirmTimeout());
        assertEquals(Duration.ofSeconds(30L), settings.getShutdownTimeout());
    }

    @Test
    void settingsRejectUnboundedValues() {
        RabbitMqTopology topology = RabbitMqTopology.builder("orders", "orders.ex", "created").build();
        RabbitMqConnectionSettings connection = RabbitMqConnectionSettings.builder().build();

        assertThrows(IllegalArgumentException.class, () ->
            RabbitMqSettings.builder(connection, topology).prefetch(0).build()
        );
        assertThrows(IllegalArgumentException.class, () ->
            RabbitMqSettings.builder(connection, topology).concurrency(0).build()
        );
        assertThrows(IllegalArgumentException.class, () ->
            RabbitMqSettings.builder(connection, topology).confirmTimeout(Duration.ZERO).build()
        );
        assertThrows(IllegalArgumentException.class, () ->
            RabbitMqSettings.builder(connection, topology).shutdownTimeout(Duration.ZERO).build()
        );
    }

    @Test
    void connectionUriParsesAndHidesCredentials() {
        RabbitMqConnectionSettings settings = RabbitMqConnectionSettings.fromUri(
            "amqp://alice:secret@broker.example:5673/kobol"
        );

        assertEquals("broker.example", settings.getHost());
        assertEquals(5673, settings.getPort());
        assertEquals("kobol", settings.getVirtualHost());
        assertEquals("alice", settings.getUsername());
        assertFalse(settings.toString().contains("secret"));
        assertTrue(settings.toString().contains("broker.example"));
    }

    @Test
    void invalidConnectionUriIsConfigurationFailure() {
        MessagingException failure = assertThrows(
            MessagingException.class,
            () -> RabbitMqConnectionSettings.fromUri("not-a-uri")
        );

        assertEquals(ErrorCategory.CONFIGURATION, failure.getCategory());
    }
}
