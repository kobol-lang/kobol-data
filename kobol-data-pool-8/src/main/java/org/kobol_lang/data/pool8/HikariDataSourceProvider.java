package org.kobol_lang.data.pool8;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.DataSourceProvider;
import org.kobol_lang.data.PoolConfig;

import javax.sql.DataSource;

/**
 * HikariCP 4 datasource adapter for the Java 8 floor.
 *
 * <p>This module is the only place that owns the Java 8 pool line. Newer JVMs
 * may use the {@code kobol-data-pool} module instead. Both expose the same
 * vendor-neutral {@link DataSourceProvider} contract.
 */
public final class HikariDataSourceProvider implements DataSourceProvider {
    private final HikariDataSource dataSource;

    public HikariDataSourceProvider(PoolConfig config) {
        try {
            HikariConfig hikari = new HikariConfig();
            hikari.setJdbcUrl(config.getJdbcUrl());
            if (config.getUsername() != null) {
                hikari.setUsername(config.getUsername());
            }
            if (config.getPassword() != null) {
                hikari.setPassword(config.getPassword());
            }
            if (config.getDriverClassName() != null) {
                hikari.setDriverClassName(config.getDriverClassName());
            }
            hikari.setPoolName(config.getPoolName());
            hikari.setMaximumPoolSize(config.getMaximumPoolSize());
            hikari.setMinimumIdle(config.getMinimumIdle());
            hikari.setConnectionTimeout(config.getConnectionTimeout().toMillis());
            hikari.setIdleTimeout(config.getIdleTimeout().toMillis());
            hikari.setMaxLifetime(config.getMaxLifetime().toMillis());
            hikari.setAutoCommit(config.isAutoCommit());
            hikari.setReadOnly(config.isReadOnly());
            this.dataSource = new HikariDataSource(hikari);
        } catch (RuntimeException failure) {
            throw new ConfigurationException(
                "Failed to create the HikariCP datasource",
                "create-pool",
                "Check the JDBC URL, driver, and pool settings.",
                failure
            );
        }
    }

    @Override
    public DataSource dataSource() {
        return dataSource;
    }

    @Override
    public boolean isClosed() {
        return dataSource.isClosed();
    }

    @Override
    public void close() {
        dataSource.close();
    }
}
