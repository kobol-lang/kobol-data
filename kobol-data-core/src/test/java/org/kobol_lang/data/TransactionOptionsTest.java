package org.kobol_lang.data;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransactionOptionsTest {

    @Test
    void defaultsAreBoundedAndReadWrite() {
        TransactionOptions options = TransactionOptions.defaults();

        assertEquals("kobol-transaction", options.getName());
        assertFalse(options.isReadOnly());
        assertEquals(IsolationLevel.DEFAULT, options.getIsolation());
        assertEquals(Duration.ofSeconds(30), options.getTimeout());
    }

    @Test
    void builderOverridesEveryValue() {
        TransactionOptions options = TransactionOptions.builder()
            .name("accept-order")
            .readOnly(true)
            .isolation(IsolationLevel.SERIALIZABLE)
            .timeout(Duration.ofSeconds(5))
            .build();

        assertEquals("accept-order", options.getName());
        assertTrue(options.isReadOnly());
        assertEquals(IsolationLevel.SERIALIZABLE, options.getIsolation());
        assertEquals(Duration.ofSeconds(5), options.getTimeout());
    }

    @Test
    void toBuilderKeepsExistingValues() {
        TransactionOptions source = TransactionOptions.builder()
            .name("report")
            .readOnly(true)
            .timeout(Duration.ofSeconds(10))
            .build();

        TransactionOptions copy = source.toBuilder().build();

        assertEquals(source.getName(), copy.getName());
        assertTrue(copy.isReadOnly());
        assertEquals(source.getIsolation(), copy.getIsolation());
        assertEquals(source.getTimeout(), copy.getTimeout());
    }

    @Test
    void rejectsInvalidValues() {
        assertThrows(IllegalArgumentException.class, () -> TransactionOptions.builder().name(" ").build());
        assertThrows(NullPointerException.class, () -> TransactionOptions.builder().isolation(null));
        assertThrows(IllegalArgumentException.class, () -> TransactionOptions.builder().timeout(Duration.ofSeconds(-1)));
    }
}
