package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.data.Page;
import org.kobol_lang.data.PageRequest;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.UnitOfWork;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Explicit JDBC operations bound to one active unit of work.
 *
 * <p>Every method takes the unit of work as its first argument. There is no
 * thread-local connection, no ambient transaction, and no string-built SQL.
 * Parameters are bound through {@link PreparedStatement} only.
 */
public final class JdbcOperations {

    /** Returns a list of mapped rows. */
    public <T> List<T> query(UnitOfWork unitOfWork, String sql, RowMapper<T> mapper, Object... params) {
        String statementText = requireSql(sql);
        RowMapper<T> rowMapper = Objects.requireNonNull(mapper, "Row mapper is required");
        Connection connection = connection(unitOfWork, "query");

        try (PreparedStatement statement = connection.prepareStatement(statementText)) {
            prepare(statement, unitOfWork, "query", params);
            try (ResultSet resultSet = statement.executeQuery()) {
                List<T> rows = new ArrayList<T>();
                while (resultSet.next()) {
                    rows.add(rowMapper.map(resultSet));
                }
                return rows;
            }
        } catch (SQLException failure) {
            throw JdbcErrors.dataAccess("query", failure);
        }
    }

    /** Returns the only row, or fails when the result set is empty or larger than one. */
    public <T> T queryOne(UnitOfWork unitOfWork, String sql, RowMapper<T> mapper, Object... params) {
        List<T> rows = query(unitOfWork, sql, mapper, params);
        if (rows.isEmpty()) {
            throw JdbcErrors.unsupported("query-one", "Expected one row but found none");
        }
        if (rows.size() > 1) {
            throw JdbcErrors.unsupported("query-one", "Expected one row but found " + rows.size());
        }
        return rows.get(0);
    }

    /** Returns the only row, or empty when the result set has no rows. */
    public <T> Optional<T> queryOptional(UnitOfWork unitOfWork, String sql, RowMapper<T> mapper, Object... params) {
        List<T> rows = query(unitOfWork, sql, mapper, params);
        if (rows.size() > 1) {
            throw JdbcErrors.unsupported("query-optional", "Expected at most one row but found " + rows.size());
        }
        return rows.isEmpty() ? Optional.<T>empty() : Optional.of(rows.get(0));
    }

    /** Runs one update statement and returns the affected row count. */
    public int update(UnitOfWork unitOfWork, String sql, Object... params) {
        String statementText = requireSql(sql);
        requireWritable(unitOfWork, "update");
        Connection connection = connection(unitOfWork, "update");

        try (PreparedStatement statement = connection.prepareStatement(statementText)) {
            prepare(statement, unitOfWork, "update", params);
            return statement.executeUpdate();
        } catch (SQLException failure) {
            throw JdbcErrors.dataAccess("update", failure);
        }
    }

    /**
     * Runs a batch with one prepared statement and bounded chunks.
     *
     * @return one result entry per bound row, in input order
     */
    public int[] batch(UnitOfWork unitOfWork, String sql, List<Object[]> rows, int chunkSize) {
        String statementText = requireSql(sql);
        Objects.requireNonNull(rows, "Batch rows are required");
        if (chunkSize < 1) {
            throw new IllegalArgumentException("Chunk size must be at least 1");
        }
        requireWritable(unitOfWork, "batch");

        if (rows.isEmpty()) {
            return new int[0];
        }

        Connection connection = connection(unitOfWork, "batch");
        List<Integer> counts = new ArrayList<Integer>();

        try (PreparedStatement statement = connection.prepareStatement(statementText)) {
            int pending = 0;
            for (Object[] row : rows) {
                ParameterBinder.bind(statement, row);
                statement.addBatch();
                pending++;
                if (pending == chunkSize) {
                    addCounts(counts, statement.executeBatch());
                    statement.clearBatch();
                    pending = 0;
                }
            }
            if (pending > 0) {
                addCounts(counts, statement.executeBatch());
            }
            return toArray(counts);
        } catch (SQLException failure) {
            throw JdbcErrors.dataAccess("batch", failure);
        }
    }

    /** Runs a count query and a bounded offset query as one page. */
    public <T> Page<T> queryPage(
        UnitOfWork unitOfWork,
        String sql,
        String countSql,
        RowMapper<T> mapper,
        PageRequest page,
        Object... params
    ) {
        Objects.requireNonNull(page, "Page request is required");
        long total = count(unitOfWork, countSql, params);
        if (total == 0L) {
            return Page.empty(page);
        }
        Object[] pagedParameters = withPaging(params, page.getLimit(), page.getOffset());
        List<T> items = query(
            unitOfWork,
            sql + " LIMIT ? OFFSET ?",
            mapper,
            pagedParameters
        );
        return new Page<T>(items, page.getOffset(), page.getLimit(), total);
    }

    /** Runs a caller-supplied count query. */
    public long count(UnitOfWork unitOfWork, String countSql, Object... params) {
        String statementText = requireSql(countSql);
        Connection connection = connection(unitOfWork, "count");

        try (PreparedStatement statement = connection.prepareStatement(statementText)) {
            prepare(statement, unitOfWork, "count", params);
            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return 0L;
                }
                return resultSet.getLong(1);
            }
        } catch (SQLException failure) {
            throw JdbcErrors.dataAccess("count", failure);
        }
    }

    /**
     * Streams rows with a fixed fetch size.
     *
     * <p>The returned stream holds the statement open. Use it inside a
     * try-with-resources block so the result set and statement always close.
     */
    public <T> Stream<T> stream(
        UnitOfWork unitOfWork,
        String sql,
        RowMapper<T> mapper,
        int fetchSize,
        Object... params
    ) {
        String statementText = requireSql(sql);
        RowMapper<T> rowMapper = Objects.requireNonNull(mapper, "Row mapper is required");
        if (fetchSize < 0) {
            throw new IllegalArgumentException("Fetch size must not be negative");
        }
        Connection connection = connection(unitOfWork, "stream");

        PreparedStatement statement = null;
        ResultSet resultSet = null;
        try {
            statement = connection.prepareStatement(
                statementText,
                ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY
            );
            statement.setFetchSize(fetchSize);
            prepare(statement, unitOfWork, "stream", params);
            resultSet = statement.executeQuery();
        } catch (SQLException failure) {
            closeQuietly(resultSet, statement);
            throw JdbcErrors.dataAccess("stream", failure);
        }

        JdbcResultSetIterator<T> iterator = new JdbcResultSetIterator<T>(statement, resultSet, rowMapper);
        return StreamSupport
            .stream(
                Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED | Spliterator.NONNULL),
                false
            )
            .onClose(iterator::close);
    }

    private static void prepare(
        PreparedStatement statement,
        UnitOfWork unitOfWork,
        String operation,
        Object[] params
    ) throws SQLException {
        if (unitOfWork instanceof JdbcUnitOfWork) {
            JdbcUnitOfWork jdbc = (JdbcUnitOfWork) unitOfWork;
            jdbc.checkTimeout(operation);
            int timeoutSeconds = jdbc.queryTimeoutSeconds();
            if (timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
        }
        ParameterBinder.bind(statement, params);
    }

    private static Connection connection(UnitOfWork unitOfWork, String operation) {
        Objects.requireNonNull(unitOfWork, "Unit of work is required");
        if (!unitOfWork.isActive()) {
            throw new TransactionException(
                "Transaction is not active",
                operation,
                "jdbc",
                ErrorCategory.TERMINAL,
                "Run data access inside TransactionRuntime.execute.",
                null
            );
        }
        try {
            return unitOfWork.resource(Connection.class);
        } catch (KobolDataException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new ConfigurationException(
                "JDBC adapter requires a connection resource",
                operation,
                "Use JdbcTransactionManager to create the unit of work.",
                failure
            );
        }
    }

    private static void requireWritable(UnitOfWork unitOfWork, String operation) {
        Objects.requireNonNull(unitOfWork, "Unit of work is required");
        if (unitOfWork.isReadOnly()) {
            throw new DataAccessException(
                "Read-only transaction rejected " + operation,
                operation,
                "jdbc",
                ErrorCategory.TERMINAL,
                "Use a read-write transaction for this operation.",
                null
            );
        }
    }

    private static String requireSql(String sql) {
        if (sql == null || sql.trim().isEmpty()) {
            throw new IllegalArgumentException("SQL is required");
        }
        return sql;
    }

    private static Object[] withPaging(Object[] params, int limit, long offset) {
        Object[] source = params == null ? new Object[0] : params;
        Object[] result = new Object[source.length + 2];
        System.arraycopy(source, 0, result, 0, source.length);
        result[source.length] = Integer.valueOf(limit);
        result[source.length + 1] = Long.valueOf(offset);
        return result;
    }

    private static void addCounts(List<Integer> counts, int[] batchCounts) {
        for (int count : batchCounts) {
            counts.add(Integer.valueOf(count));
        }
    }

    private static int[] toArray(List<Integer> counts) {
        int[] result = new int[counts.size()];
        for (int index = 0; index < result.length; index++) {
            result[index] = counts.get(index).intValue();
        }
        return result;
    }

    private static void closeQuietly(ResultSet resultSet, PreparedStatement statement) {
        if (resultSet != null) {
            try {
                resultSet.close();
            } catch (SQLException ignored) {
                // The original execution failure is the one worth reporting.
            }
        }
        if (statement != null) {
            try {
                statement.close();
            } catch (SQLException ignored) {
                // The original execution failure is the one worth reporting.
            }
        }
    }
}
