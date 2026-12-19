package org.kobol_lang.data;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PoolConfigTest {

    @Test
    void appliesSafeDefaults() {
        PoolConfig config = PoolConfig.builder("jdbc:h2:mem:pool").build();

        assertEquals("kobol-data", config.getPoolName());
        assertEquals(10, config.getMaximumPoolSize());
        assertEquals(10, config.getMinimumIdle());
        assertEquals(Duration.ofSeconds(30), config.getConnectionTimeout());
        assertTrue(config.isAutoCommit());
        assertFalse(config.isReadOnly());
    }

    @Test
    void rejectsUnsafeSettings() {
        assertThrows(IllegalArgumentException.class, () -> PoolConfig.builder(" ").build());
        assertThrows(IllegalArgumentException.class,
            () -> PoolConfig.builder("jdbc:h2:mem:pool").maximumPoolSize(0).build());
        assertThrows(IllegalArgumentException.class,
            () -> PoolConfig.builder("jdbc:h2:mem:pool").maximumPoolSize(2).minimumIdle(3).build());
        assertThrows(IllegalArgumentException.class,
            () -> PoolConfig.builder("jdbc:h2:mem:pool").connectionTimeout(Duration.ofMillis(100)).build());
        assertThrows(IllegalArgumentException.class,
            () -> PoolConfig.builder("jdbc:h2:mem:pool").idleTimeout(Duration.ofSeconds(5)).build());
        assertThrows(IllegalArgumentException.class,
            () -> PoolConfig.builder("jdbc:h2:mem:pool").maxLifetime(Duration.ofSeconds(10)).build());
    }

    @Test
    void allowsDisabledTimeouts() {
        PoolConfig config = PoolConfig.builder("jdbc:h2:mem:pool")
            .idleTimeout(Duration.ZERO)
            .maxLifetime(Duration.ZERO)
            .minimumIdle(0)
            .build();

        assertEquals(Duration.ZERO, config.getIdleTimeout());
        assertEquals(Duration.ZERO, config.getMaxLifetime());
        assertEquals(0, config.getMinimumIdle());
    }
}
