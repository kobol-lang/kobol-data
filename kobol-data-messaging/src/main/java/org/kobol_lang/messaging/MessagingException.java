package org.kobol_lang.messaging;

import org.kobol_lang.data.KobolDataException;

/** Typed failure from a messaging publisher or consumer. */
public class MessagingException extends KobolDataException {
    private static final long serialVersionUID = 1L;

    public MessagingException(
        String message,
        String operation,
        String resource,
        org.kobol_lang.data.ErrorCategory category,
        String remediation,
        Throwable cause
    ) {
        super(message, operation, resource, category, remediation, cause);
    }
}
