package org.kobol_lang.data;

import javax.sql.DataSource;

/**
 * Owns one configured JDBC datasource and its lifecycle.
 *
 * <p>The provider is the only place that knows how a pool or driver is created.
 * Callers receive a standard {@link DataSource} and never a vendor type.
 */
public interface DataSourceProvider extends AutoCloseable {

    /** Returns the ready datasource. The provider keeps ownership. */
    DataSource dataSource();

    /** Returns {@code true} after {@link #close()} has released the datasource. */
    boolean isClosed();

    /** Releases the datasource and every connection it owns. */
    @Override
    void close();
}
