package org.kobol_lang.data;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PageRequestTest {

    @Test
    void firstIsOffsetZero() {
        PageRequest request = PageRequest.first(25);

        assertEquals(0L, request.getOffset());
        assertEquals(25, request.getLimit());
    }

    @Test
    void acceptsTheMaximumLimit() {
        PageRequest request = PageRequest.of(10L, PageRequest.MAX_LIMIT);

        assertEquals(10L, request.getOffset());
        assertEquals(PageRequest.MAX_LIMIT, request.getLimit());
    }

    @Test
    void rejectsUnboundedOrNegativeValues() {
        assertThrows(IllegalArgumentException.class, () -> PageRequest.of(-1L, 10));
        assertThrows(IllegalArgumentException.class, () -> PageRequest.of(0L, 0));
        assertThrows(IllegalArgumentException.class, () -> PageRequest.of(0L, PageRequest.MAX_LIMIT + 1));
    }
}
