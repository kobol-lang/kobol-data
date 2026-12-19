package org.kobol_lang.data;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KobolDataExceptionTest {

    @Test
    void carriesOperationResourceCategoryAndRemediation() {
        TransactionException failure = new TransactionException(
            "commit failed",
            "commit",
            "jdbc",
            ErrorCategory.RETRYABLE,
            "Retry with bounded backoff.",
            null
        );

        assertEquals("commit", failure.getOperation());
        assertEquals("jdbc", failure.getResource());
        assertEquals(ErrorCategory.RETRYABLE, failure.getCategory());
        assertEquals("Retry with bounded backoff.", failure.getRemediation());
        assertTrue(failure.isRetryable());
    }

    @Test
    void configurationFailuresAreTerminalAndRetryFree() {
        ConfigurationException failure = new ConfigurationException(
            "bad pool",
            "create-pool",
            "Check the JDBC URL.",
            null
        );

        assertEquals("configuration", failure.getResource());
        assertEquals(ErrorCategory.CONFIGURATION, failure.getCategory());
        assertFalse(failure.isRetryable());
    }

    @Test
    void requiresSafeDiagnosticFields() {
        assertThrows(IllegalArgumentException.class,
            () -> new DataAccessException("x", " ", "jdbc", ErrorCategory.TERMINAL, "fix", null));
        assertThrows(NullPointerException.class,
            () -> new DataAccessException("x", "query", "jdbc", null, "fix", null));
    }
}
