package org.kobol_lang.messaging.kafka;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.MessagingException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class KafkaErrorsTest {

    @Test
    void configurationFailuresAreNotRetried() {
        assertEquals(ErrorCategory.CONFIGURATION, KafkaErrors.category(new AuthenticationException("bad credentials")));
        assertEquals(ErrorCategory.CONFIGURATION, KafkaErrors.category(new AuthorizationException("denied")));
        assertEquals(
            ErrorCategory.CONFIGURATION,
            KafkaErrors.category(new InvalidConfigurationException("bad property"))
        );
    }

    @Test
    void terminalProducerAndRecordFailuresAreNotRetried() {
        assertEquals(ErrorCategory.TERMINAL, KafkaErrors.category(new ProducerFencedException("fenced")));
        assertEquals(ErrorCategory.TERMINAL, KafkaErrors.category(new RecordTooLargeException("too large")));
        assertEquals(ErrorCategory.TERMINAL, KafkaErrors.category(new SerializationException("bad bytes")));
        assertEquals(ErrorCategory.TERMINAL, KafkaErrors.category(new IllegalArgumentException("bad input")));
    }

    @Test
    void brokerAndNetworkFailuresAreRetryable() {
        assertEquals(ErrorCategory.RETRYABLE, KafkaErrors.category(new TimeoutException("broker slow")));
        assertEquals(ErrorCategory.RETRYABLE, KafkaErrors.category(new IOException("connection reset")));
        assertEquals(ErrorCategory.RETRYABLE, KafkaErrors.category(new org.apache.kafka.common.KafkaException("boom")));
    }

    @Test
    void typedFailuresExposeOperationAndRemediationWithoutPayload() {
        MessagingException publish = KafkaErrors.publish(new TimeoutException("broker down"));

        assertEquals("publish", publish.getOperation());
        assertEquals("kafka", publish.getResource());
        assertEquals(ErrorCategory.RETRYABLE, publish.getCategory());
        assertFalse(publish.getMessage().contains("payload"));
        assertFalse(publish.getMessage().isEmpty());
        assertFalse(publish.getRemediation().isEmpty());
    }

    @Test
    void closedClientFailureIsTerminal() {
        MessagingException failure = KafkaErrors.closed("consume");

        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
        assertEquals("consume", failure.getOperation());
    }

    @Test
    void acknowledgementUsesTypedCategory() {
        assertEquals(
            Acknowledgement.REJECT,
            KafkaErrors.acknowledgement(new MessagingException(
                "terminal",
                "consume",
                "kafka",
                ErrorCategory.TERMINAL,
                "fix",
                null
            ))
        );
        assertEquals(
            Acknowledgement.REJECT,
            KafkaErrors.acknowledgement(new MessagingException(
                "configuration",
                "consume",
                "kafka",
                ErrorCategory.CONFIGURATION,
                "fix",
                null
            ))
        );
        assertEquals(
            Acknowledgement.RETRY,
            KafkaErrors.acknowledgement(new MessagingException(
                "retryable",
                "consume",
                "kafka",
                ErrorCategory.RETRYABLE,
                "fix",
                null
            ))
        );
        assertEquals(
            Acknowledgement.RETRY,
            KafkaErrors.acknowledgement(new IllegalStateException("untyped"))
        );
    }
}
