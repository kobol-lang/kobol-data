package org.kobol_lang.messaging;

/** Header names used by Kobol messaging envelopes. */
public final class MessageHeaders {

    /** Number of delivery attempts already made for the message. */
    public static final String ATTEMPTS = "kobol-attempts";

    /** Stable message id mirror, for transports that do not carry a message id property. */
    public static final String MESSAGE_ID = "kobol-message-id";

    /** Correlation id mirror. */
    public static final String CORRELATION_ID = "kobol-correlation-id";

    /** Id of the message that caused this message. */
    public static final String CAUSATION_ID = "kobol-causation-id";

    private MessageHeaders() {
    }
}
