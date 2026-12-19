package org.kobol_lang.data;

/** Failure class that tells a caller whether a retry can succeed. */
public enum ErrorCategory {

    /** The operation can succeed after a bounded delay. */
    RETRYABLE,

    /** The operation cannot succeed without changing the request or the data. */
    TERMINAL,

    /** The operation lost an optimistic lock or a concurrent race. */
    CONCURRENCY,

    /** The operation used invalid configuration or an unsupported resource. */
    CONFIGURATION
}
