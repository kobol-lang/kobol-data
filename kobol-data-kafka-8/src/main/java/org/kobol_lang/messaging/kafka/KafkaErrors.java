package org.kobol_lang.messaging.kafka;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.MessagingException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.errors.RecordTooLargeException;

/**
 * Maps Kafka client failures to typed Kobol messaging errors.
 *
 * <p>A broker or network outage is {@code RETRYABLE}. Invalid credentials,
 * unsupported versions, and fenced producers are configuration or terminal
 * failures. No message body, key, or credential is copied into the diagnostic.
 */
final class KafkaErrors {
    private KafkaErrors() {
    }

    static MessagingException publish(Throwable failure) {
        return error("Kafka publish failed", "publish", category(failure), failure);
    }

    static MessagingException consume(Throwable failure) {
        return error("Kafka consume failed", "consume", category(failure), failure);
    }

    static MessagingException commit(Throwable failure) {
        return error("Kafka offset commit failed", "commit", category(failure), failure);
    }

    static MessagingException deadLetter(Throwable failure) {
        return error("Kafka dead-letter publish failed", "dead-letter", category(failure), failure);
    }

    static MessagingException start(Throwable failure) {
        return error("Kafka consumer start failed", "start", category(failure), failure);
    }

    static MessagingException configuration(String message, Throwable failure) {
        return error(message, "configure", ErrorCategory.CONFIGURATION, failure);
    }

    static MessagingException closed(String operation) {
        return error(
            "Kafka client is closed",
            operation,
            ErrorCategory.TERMINAL,
            null
        );
    }

    static Acknowledgement acknowledgement(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof KobolDataException) {
                ErrorCategory category = ((KobolDataException) current).getCategory();
                if (category == ErrorCategory.TERMINAL || category == ErrorCategory.CONFIGURATION) {
                    return Acknowledgement.REJECT;
                }
                return Acknowledgement.RETRY;
            }
            current = current.getCause();
        }
        return Acknowledgement.RETRY;
    }

    static ErrorCategory category(Throwable failure) {
        if (failure instanceof AuthenticationException
            || failure instanceof AuthorizationException
            || failure instanceof InvalidConfigurationException
            || failure instanceof ConfigException
            || failure instanceof UnsupportedVersionException) {
            return ErrorCategory.CONFIGURATION;
        }
        if (failure instanceof ProducerFencedException
            || failure instanceof InvalidProducerEpochException) {
            return ErrorCategory.TERMINAL;
        }
        if (failure instanceof SerializationException
            || failure instanceof RecordTooLargeException
            || failure instanceof InvalidRecordException
            || failure instanceof IllegalArgumentException) {
            return ErrorCategory.TERMINAL;
        }
        if (failure instanceof RetriableException
            || failure instanceof org.apache.kafka.common.errors.TimeoutException
            || failure instanceof InterruptException
            || failure instanceof java.util.concurrent.TimeoutException
            || failure instanceof java.io.IOException) {
            return ErrorCategory.RETRYABLE;
        }
        if (failure instanceof KafkaException) {
            return ErrorCategory.RETRYABLE;
        }
        return ErrorCategory.RETRYABLE;
    }

    private static MessagingException error(
        String message,
        String operation,
        ErrorCategory category,
        Throwable failure
    ) {
        return new MessagingException(
            message,
            operation,
            "kafka",
            category,
            remediation(category),
            failure
        );
    }

    private static String remediation(ErrorCategory category) {
        switch (category) {
            case CONFIGURATION:
                return "Check the bootstrap servers, credentials, topic names, and consumer group.";
            case TERMINAL:
                return "Fix the message or producer identity; retrying the same request cannot succeed.";
            case CONCURRENCY:
                return "Retry after the competing producer or consumer finishes.";
            case RETRYABLE:
            default:
                return "Check broker availability, then retry within the configured delivery timeout.";
        }
    }
}
