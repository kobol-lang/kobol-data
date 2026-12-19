package org.kobol_lang.data.pool;

import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.PoolConfig;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.jdbc.JdbcOperations;
import org.kobol_lang.data.jdbc.JdbcTransactionManager;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HikariDataSourceProviderTest {

    @Test
    void startsUsesAndClosesThePool() {
        PoolConfig config = PoolConfig.builder("jdbc:h2:mem:pool17;DB_CLOSE_DELAY=-1")
            .driverClassName("org.h2.Driver")
            .poolName("pool17-test")
            .maximumPoolSize(3)
            .minimumIdle(1)
            .build();

        HikariDataSourceProvider provider = new HikariDataSourceProvider(config);
        try {
            JdbcTransactionManager transactions = new JdbcTransactionManager(provider.dataSource());
            JdbcOperations operations = new JdbcOperations();

            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                operations.update(unitOfWork, "CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(20))");
                operations.update(unitOfWork, "INSERT INTO items (id, name) VALUES (?, ?)", 1, "one");
                return null;
            });

            String name = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
                operations.queryOne(unitOfWork, "SELECT name FROM items WHERE id = ?", rs -> rs.getString(1), 1)
            );

            assertEquals("one", name);
        } finally {
            provider.close();
        }

        assertTrue(provider.isClosed());
    }

    @Test
    void invalidDriverBecomesTypedConfigurationFailure() {
        PoolConfig config = PoolConfig.builder("jdbc:missing:test")
            .driverClassName("org.kobol_lang.missing.Driver")
            .build();

        assertThrows(ConfigurationException.class, () -> new HikariDataSourceProvider(config));
    }
}
