package org.kobol_lang.data.pool;

import org.kobol_lang.data.PoolConfig;

/** Plain-language entry point for constructing the HikariCP adapter. */
public final class KobolDataPool {
    private KobolDataPool() {
    }

    public static HikariDataSourceProvider create(
        String jdbcUrl,
        String username,
        String password,
        String poolName,
        long maximumPoolSize
    ) {
        PoolConfig config = PoolConfig.builder(jdbcUrl)
            .username(username)
            .password(password)
            .poolName(poolName)
            .maximumPoolSize(Math.toIntExact(maximumPoolSize))
            .build();
        return new HikariDataSourceProvider(config);
    }
}
