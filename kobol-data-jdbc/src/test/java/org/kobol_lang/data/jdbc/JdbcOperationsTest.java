package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.Page;
import org.kobol_lang.data.PageRequest;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionWork;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcOperationsTest {
    private static final String INSERT =
        "INSERT INTO records (id, amount, note, created_at) VALUES (?, ?, ?, ?)";
    private static final Instant CREATED_AT = Instant.parse("2026-12-04T01:02:03.123Z");

    private JdbcDataSource dataSource;
    private JdbcTransactionManager transactions;
    private JdbcOperations operations;

    @BeforeEach
    void setUp() {
        dataSource = TestDatabase.dataSource();
        TestDatabase.execute(dataSource,
            "CREATE TABLE records (id INT PRIMARY KEY, amount DECIMAL(12, 2), note VARCHAR(200), created_at TIMESTAMP)");
        transactions = new JdbcTransactionManager(dataSource);
        operations = new JdbcOperations();
    }

    @Test
    void bindsParametersInsteadOfBuildingSql() {
        String note = "O'Brien -- DROP TABLE records";

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            operations.update(unitOfWork, INSERT, 1, new BigDecimal("12.34"), note, CREATED_AT);
            return null;
        });

        String stored = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.queryOne(unitOfWork, "SELECT note FROM records WHERE id = ?", rs -> rs.getString(1), 1)
        );

        assertEquals(note, stored);
        assertEquals(1L, TestDatabase.count(dataSource, "records"));
    }

    @Test
    void roundTripsBigDecimalAndInstant() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            operations.update(unitOfWork, INSERT, 1, new BigDecimal("99999999.99"), "amount", CREATED_AT);
            return null;
        });

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            BigDecimal amount = operations.queryOne(
                unitOfWork,
                "SELECT amount FROM records WHERE id = ?",
                rs -> rs.getBigDecimal(1),
                1
            );
            Instant createdAt = operations.queryOne(
                unitOfWork,
                "SELECT created_at FROM records WHERE id = ?",
                rs -> rs.getTimestamp(1).toInstant(),
                1
            );
            assertEquals(0, new BigDecimal("99999999.99").compareTo(amount));
            assertEquals(CREATED_AT, createdAt);
            return null;
        });
    }

    @Test
    void queryOneRejectsMissingAndMultipleRows() {
        DataAccessException missing = assertThrows(DataAccessException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork ->
                operations.queryOne(unitOfWork, "SELECT id FROM records", rs -> rs.getInt(1))
            )
        );
        assertEquals(ErrorCategory.TERMINAL, missing.getCategory());

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            operations.update(unitOfWork, INSERT, 1, new BigDecimal("1.00"), "one", CREATED_AT);
            operations.update(unitOfWork, INSERT, 2, new BigDecimal("2.00"), "two", CREATED_AT);
            return null;
        });

        assertThrows(DataAccessException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork ->
                operations.queryOne(unitOfWork, "SELECT id FROM records", rs -> rs.getInt(1))
            )
        );
    }

    @Test
    void queryOptionalReturnsEmptyWithoutFailing() {
        Optional<Integer> value = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.queryOptional(unitOfWork, "SELECT id FROM records WHERE id = ?", rs -> rs.getInt(1), 99)
        );

        assertFalse(value.isPresent());
    }

    @Test
    void batchUsesBoundedChunksAndWritesEveryRow() {
        List<Object[]> rows = new ArrayList<Object[]>();
        for (int id = 1; id <= 5; id++) {
            rows.add(new Object[] {id, new BigDecimal(id + ".00"), "row-" + id, CREATED_AT});
        }

        int[] counts = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.batch(unitOfWork, INSERT, rows, 2)
        );

        assertEquals(5, counts.length);
        assertEquals(5L, TestDatabase.count(dataSource, "records"));
    }

    @Test
    void streamReturnsEveryRowAndClosesItsResources() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            for (int id = 1; id <= 10; id++) {
                operations.update(unitOfWork, INSERT, id, new BigDecimal(id + ".00"), "row-" + id, CREATED_AT);
            }
            return null;
        });

        int streamed = transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            int count = 0;
            try (Stream<Integer> stream = operations.stream(
                unitOfWork,
                "SELECT id FROM records ORDER BY id",
                rs -> rs.getInt(1),
                3
            )) {
                java.util.Iterator<Integer> iterator = stream.iterator();
                while (iterator.hasNext()) {
                    iterator.next();
                    count++;
                }
            }
            assertEquals(10, operations.query(unitOfWork, "SELECT id FROM records", rs -> rs.getInt(1)).size());
            return count;
        });

        assertEquals(10, streamed);
    }

    @Test
    void paginatesWithTotalAndBounds() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            for (int id = 1; id <= 5; id++) {
                operations.update(unitOfWork, INSERT, id, new BigDecimal(id + ".00"), "row-" + id, CREATED_AT);
            }
            return null;
        });

        Page<Integer> first = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.queryPage(
                unitOfWork,
                "SELECT id FROM records ORDER BY id",
                "SELECT COUNT(*) FROM records",
                rs -> rs.getInt(1),
                PageRequest.first(2)
            )
        );

        assertEquals(2, first.getItems().size());
        assertEquals(5L, first.getTotal());
        assertEquals(3L, first.getTotalPages());
        assertTrue(first.hasNext());
        assertFalse(first.hasPrevious());

        Page<Integer> last = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.queryPage(
                unitOfWork,
                "SELECT id FROM records ORDER BY id",
                "SELECT COUNT(*) FROM records",
                rs -> rs.getInt(1),
                PageRequest.of(4L, 2)
            )
        );

        assertEquals(1, last.getItems().size());
        assertEquals(Integer.valueOf(5), last.getItems().get(0));
        assertFalse(last.hasNext());
        assertTrue(last.hasPrevious());
    }

    @Test
    void invalidSqlProducesTypedTerminalError() {
        DataAccessException failure = assertThrows(DataAccessException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork ->
                operations.query(unitOfWork, "SELECT missing_column FROM records", rs -> rs.getInt(1))
            )
        );

        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
        assertEquals("query", failure.getOperation());
        assertEquals("jdbc", failure.getResource());
    }

    @Test
    void rowMapperFailureIsTyped() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            operations.update(unitOfWork, INSERT, 1, new BigDecimal("1.00"), "one", CREATED_AT);
            return null;
        });

        DataAccessException failure = assertThrows(DataAccessException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork ->
                operations.query(unitOfWork, "SELECT id FROM records", rs -> {
                    throw new SQLException("mapper failed");
                })
            )
        );

        assertEquals("query", failure.getOperation());
    }

    @Test
    void emptyBatchIsANoOp() {
        int[] counts = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.batch(unitOfWork, INSERT, new ArrayList<Object[]>(), 10)
        );

        assertEquals(0, counts.length);
    }

    @Test
    void batchRequiresAValidChunkSize() {
        assertThrows(IllegalArgumentException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork ->
                operations.batch(unitOfWork, INSERT, new ArrayList<Object[]>(), 0)
            )
        );
    }

    @Test
    void transactionWorkTypeIsExplicit() {
        TransactionWork<Long> work = unitOfWork -> operations.count(unitOfWork, "SELECT COUNT(*) FROM records");
        Long count = transactions.execute(TransactionOptions.defaults(), work);
        assertEquals(Long.valueOf(0L), count);
    }
}
