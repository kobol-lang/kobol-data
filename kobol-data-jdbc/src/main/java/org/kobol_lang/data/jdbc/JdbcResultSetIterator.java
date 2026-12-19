package org.kobol_lang.data.jdbc;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Iterator;
import java.util.NoSuchElementException;

/** Lazy iterator over a result set. Closing it closes the result set and statement. */
final class JdbcResultSetIterator<T> implements Iterator<T> {
    private final PreparedStatement statement;
    private final ResultSet resultSet;
    private final RowMapper<T> mapper;

    private boolean fetched;
    private boolean available;
    private boolean closed;

    JdbcResultSetIterator(PreparedStatement statement, ResultSet resultSet, RowMapper<T> mapper) {
        this.statement = statement;
        this.resultSet = resultSet;
        this.mapper = mapper;
    }

    @Override
    public boolean hasNext() {
        if (closed) {
            return false;
        }
        if (!fetched) {
            try {
                available = resultSet.next();
                fetched = true;
            } catch (SQLException failure) {
                closeQuietly();
                throw JdbcErrors.dataAccess("stream", failure);
            }
        }
        return available;
    }

    @Override
    public T next() {
        if (!hasNext()) {
            throw new NoSuchElementException("No more rows");
        }
        fetched = false;
        try {
            return mapper.map(resultSet);
        } catch (SQLException failure) {
            closeQuietly();
            throw JdbcErrors.dataAccess("stream-map", failure);
        }
    }

    @Override
    public void remove() {
        throw new UnsupportedOperationException("remove");
    }

    void close() {
        if (closed) {
            return;
        }
        closed = true;
        SQLException failure = closeOne(resultSet, null);
        failure = closeOne(statement, failure);
        if (failure != null) {
            throw JdbcErrors.dataAccess("stream-close", failure);
        }
    }

    private void closeQuietly() {
        try {
            close();
        } catch (RuntimeException ignored) {
            // The original read failure is the one worth reporting.
        }
    }

    private static SQLException closeOne(AutoCloseable resource, SQLException first) {
        try {
            resource.close();
            return first;
        } catch (Exception failure) {
            if (first != null) {
                first.addSuppressed(failure);
                return first;
            }
            return failure instanceof SQLException ? (SQLException) failure : new SQLException(failure);
        }
    }
}
