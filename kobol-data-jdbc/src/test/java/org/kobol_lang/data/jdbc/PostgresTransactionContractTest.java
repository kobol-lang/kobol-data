package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.TransactionOptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Contract tests against a real PostgreSQL server.
 *
 * <p>CI supplies {@code KOBOL_PG_URL}. Local builds skip the class when the
 * variable is absent. Set {@code KOBOL_PG_USER} and {@code KOBOL_PG_PASSWORD}
 * when the server needs credentials.
 */
@EnabledIfEnvironmentVariable(named = "KOBOL_PG_URL", matches = ".+")
class PostgresTransactionContractTest {
    private static final String INSERT =
        "INSERT INTO kobol_ledger (id, amount, note) VALUES (?, ?, ?)";

    private PGSimpleDataSource dataSource;
    private JdbcTransactionManager transactions;
    private JdbcOperations operations;

    @BeforeEach
    void setUp() {
        dataSource = new PGSimpleDataSource();
        dataSource.setUrl(require("KOBOL_PG_URL"));
        String user = System.getenv("KOBOL_PG_USER");
        if (user != null) {
            dataSource.setUser(user);
        }
        String password = System.getenv("KOBOL_PG_PASSWORD");
        if (password != null) {
            dataSource.setPassword(password);
        }
        transactions = new JdbcTransactionManager(dataSource);
        operations = new JdbcOperations();
        execute("DROP TABLE IF EXISTS kobol_ledger");
        execute("CREATE TABLE kobol_ledger (id INT PRIMARY KEY, amount NUMERIC(12, 2) NOT NULL, note TEXT)");
    }

    @Test
    void commitPersists() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            operations.update(unitOfWork, INSERT, 1, new BigDecimal("10.00"), "committed");
            return null;
        });

        assertEquals(1L, count());
    }

    @Test
    void rollbackRemovesEveryPartialWrite() {
        assertThrows(IllegalStateException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                operations.update(unitOfWork, INSERT, 1, new BigDecimal("10.00"), "rolled back");
                throw new IllegalStateException("stop");
            })
        );

        assertEquals(0L, count());
    }

    @Test
    void batchUsesBoundedChunks() {
        List<Object[]> rows = new ArrayList<Object[]>();
        for (int id = 1; id <= 7; id++) {
            rows.add(new Object[] {id, new BigDecimal(id + ".00"), "row-" + id});
        }

        int[] counts = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.batch(unitOfWork, INSERT, rows, 3)
        );

        assertEquals(7, counts.length);
        assertEquals(7L, count());
    }

    @Test
    void parametersAreNeverConcatenated() {
        String note = "x'); DROP TABLE kobol_ledger; --";

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            operations.update(unitOfWork, INSERT, 1, new BigDecimal("1.00"), note);
            return null;
        });

        String stored = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.queryOne(unitOfWork, "SELECT note FROM kobol_ledger WHERE id = ?", rs -> rs.getString(1), 1)
        );

        assertEquals(note, stored);
        assertEquals(1L, count());
    }

    private long count() {
        return transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            operations.count(unitOfWork, "SELECT COUNT(*) FROM kobol_ledger")
        );
    }

    private void execute(String sql) {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException failure) {
            throw new IllegalStateException("PostgreSQL fixture failed", failure);
        }
    }

    private static String require(String name) {
        String value = System.getenv(name);
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalStateException(name + " is required");
        }
        return value;
    }
}
