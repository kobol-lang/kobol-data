package org.kobol_lang.data.jpa;

import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.data.OptimisticLockException;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JpaErrorsTest {

    @Test
    void optimisticLockKeepsConcurrencyCategory() {
        KobolDataException failure = JpaErrors.repository(
            "save",
            new jakarta.persistence.OptimisticLockException("stale")
        );

        assertInstanceOf(OptimisticLockException.class, failure);
        assertEquals(ErrorCategory.CONCURRENCY, failure.getCategory());
        assertFalse(failure.isRetryable());
    }

    @Test
    void uniqueViolationBecomesTerminalDataAccessFailure() {
        SQLException sql = new SQLException("duplicate", "23505");
        DataAccessException failure = JpaErrors.dataAccess("flush", new RuntimeException(sql));

        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
        assertEquals("flush", failure.getOperation());
        assertEquals("jpa", failure.getResource());
        assertEquals(sql, failure.getCause().getCause());
    }

    @Test
    void connectionFailureBecomesRetryable() {
        SQLException sql = new SQLException("down", "08006");
        DataAccessException failure = JpaErrors.dataAccess("find", sql);

        assertEquals(ErrorCategory.RETRYABLE, failure.getCategory());
    }

    @Test
    void unloadedAttributeNamesTheAttributeAndPlan() {
        DataAccessException failure = JpaErrors.unloaded(
            "find",
            "Order",
            "lines",
            FetchPlan.of("customer")
        );

        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
        assertTrue(failure.getMessage().contains("lines"));
        assertTrue(failure.getMessage().contains("Order"));
        assertTrue(failure.getMessage().contains("customer"));
    }
}
