package org.kobol_lang.messaging.rabbitmq;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.messaging.MessagingException;

/** Maps RabbitMQ client failures to typed Kobol messaging errors. */
final class RabbitMqErrors {
    private RabbitMqErrors() {
    }

    static MessagingException publish(String operation, Exception failure) {
        return new MessagingException(
            "RabbitMQ publish failed",
            operation,
            "rabbitmq",
            ErrorCategory.RETRYABLE,
            "Check broker availability, then retry the publish.",
            failure
        );
    }

    static MessagingException start(String message, Exception failure) {
        return new MessagingException(
            message,
            "start",
            "rabbitmq",
            ErrorCategory.RETRYABLE,
            "Check broker availability, credentials, and topology names, then restart.",
            failure
        );
    }

    static MessagingException configuration(String message, Exception failure) {
        return new MessagingException(
            message,
            "configure",
            "rabbitmq",
            ErrorCategory.CONFIGURATION,
            "Check the broker URI, credentials, and topology names.",
            failure
        );
    }
}
