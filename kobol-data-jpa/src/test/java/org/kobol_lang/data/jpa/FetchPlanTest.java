package org.kobol_lang.data.jpa;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FetchPlanTest {

    @Test
    void keepsNestedPathsAndRemovesDuplicates() {
        FetchPlan plan = FetchPlan.of("lines", "customer.address", "lines");

        assertEquals(Arrays.asList("lines", "customer.address"), plan.getAttributePaths());
    }

    @Test
    void withReturnsANewPlan() {
        FetchPlan base = FetchPlan.of("lines");
        FetchPlan extended = base.with("customer");

        assertEquals(Arrays.asList("lines"), base.getAttributePaths());
        assertEquals(Arrays.asList("lines", "customer"), extended.getAttributePaths());
    }

    @Test
    void rejectsMalformedPaths() {
        assertThrows(IllegalArgumentException.class, () -> FetchPlan.of("lines where 1=1"));
        assertThrows(IllegalArgumentException.class, () -> FetchPlan.of(""));
        assertThrows(NullPointerException.class, () -> FetchPlan.of((String[]) null));
    }

    @Test
    void emptyPlanIsExplicit() {
        assertTrue(FetchPlan.none().isEmpty());
        assertTrue(FetchPlan.of().isEmpty());
        assertEquals(FetchPlan.none(), FetchPlan.of());
    }
}
