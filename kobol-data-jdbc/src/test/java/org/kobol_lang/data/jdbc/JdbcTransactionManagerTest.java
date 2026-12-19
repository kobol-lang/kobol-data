package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.DataAccessException;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.TransactionException;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionSavepoint;
import org.kobol_lang.data.TransactionWork;
import org.kobol_lang.data.UnitOfWork;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcTransactionManagerTest {
    private JdbcDataSource dataSource;
    private JdbcTransactionManager transactions;

    @BeforeEach
    void setUp() {
        dataSource = TestDatabase.dataSource();
        TestDatabase.execute(dataSource, "CREATE TABLE ledger (id INT PRIMARY KEY, amount INT NOT NULL)");
        TestDatabase.execute(dataSource, "CREATE TABLE outbox (id VARCHAR(40) PRIMARY KEY)");
        transactions = new JdbcTransactionManager(dataSource);
    }

    @Test
    void commitsNormalCompletion() {
        transactions.execute(TransactionOptions.defaults(), insert(1, 100));

        assertEquals(1L, TestDatabase.count(dataSource, "ledger"));
    }

    @Test
    void rollsBackWhenWorkThrows() {
        assertThrows(IllegalStateException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                insert(1, 100).execute(unitOfWork);
                throw new IllegalStateException("business failure");
            })
        );

        assertEquals(0L, TestDatabase.count(dataSource, "ledger"));
    }

    @Test
    void commitPersistsBusinessAndOutboxRecordsTogether() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            insert(1, 100).execute(unitOfWork);
            new JdbcOperations().update(unitOfWork, "INSERT INTO outbox (id) VALUES (?)", "message-1");
            return null;
        });

        assertEquals(1L, TestDatabase.count(dataSource, "ledger"));
        assertEquals(1L, TestDatabase.count(dataSource, "outbox"));
    }

    @Test
    void rollbackLeavesNoBusinessOrOutboxRecord() {
        assertThrows(IllegalStateException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                insert(1, 100).execute(unitOfWork);
                new JdbcOperations().update(unitOfWork, "INSERT INTO outbox (id) VALUES (?)", "message-1");
                throw new IllegalStateException("stop after outbox append");
            })
        );

        assertEquals(0L, TestDatabase.count(dataSource, "ledger"));
        assertEquals(0L, TestDatabase.count(dataSource, "outbox"));
    }

    @Test
    void explicitRollbackCommitsNothing() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            insert(1, 100).execute(unitOfWork);
            unitOfWork.rollback();
            return null;
        });

        assertEquals(0L, TestDatabase.count(dataSource, "ledger"));
    }

    @Test
    void rollbackOnlyForcesRollbackWithoutAnException() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            insert(1, 100).execute(unitOfWork);
            unitOfWork.markRollbackOnly();
            return null;
        });

        assertEquals(0L, TestDatabase.count(dataSource, "ledger"));
    }

    @Test
    void readOnlyRejectsWrites() {
        DataAccessException failure = assertThrows(DataAccessException.class, () ->
            transactions.execute(
                TransactionOptions.builder().readOnly(true).build(),
                insert(1, 100)
            )
        );

        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
        assertEquals(0L, TestDatabase.count(dataSource, "ledger"));
    }

    @Test
    void savepointRollbackKeepsEarlierWork() {
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            JdbcOperations operations = new JdbcOperations();
            operations.update(unitOfWork, "INSERT INTO ledger (id, amount) VALUES (?, ?)", 1, 100);
            TransactionSavepoint savepoint = unitOfWork.createSavepoint("after-first");
            operations.update(unitOfWork, "INSERT INTO ledger (id, amount) VALUES (?, ?)", 2, 200);
            unitOfWork.rollbackTo(savepoint);
            return null;
        });

        assertEquals(1L, TestDatabase.count(dataSource, "ledger"));
        Integer amount = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            new JdbcOperations().queryOne(unitOfWork, "SELECT amount FROM ledger WHERE id = ?", rs -> rs.getInt(1), 1)
        );
        assertEquals(Integer.valueOf(100), amount);
    }

    @Test
    void releasedSavepointCannotBeUsedAgain() {
        TransactionSavepoint[] released = new TransactionSavepoint[1];

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            released[0] = unitOfWork.createSavepoint("released");
            unitOfWork.releaseSavepoint(released[0]);
            return null;
        });

        assertThrows(TransactionException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                unitOfWork.rollbackTo(released[0]);
                return null;
            })
        );
    }

    @Test
    void duplicateSavepointNameIsRejected() {
        assertThrows(TransactionException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                unitOfWork.createSavepoint("same-name");
                unitOfWork.createSavepoint("same-name");
                return null;
            })
        );
    }

    @Test
    void savepointMustBelongToTheSameTransaction() {
        TransactionSavepoint[] leaked = new TransactionSavepoint[1];

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            leaked[0] = unitOfWork.createSavepoint("leak");
            return null;
        });

        assertThrows(TransactionException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                unitOfWork.rollbackTo(leaked[0]);
                return null;
            })
        );
    }

    @Test
    void transactionStateDoesNotLeakBetweenThreads() throws Exception {
        CountDownLatch bothStarted = new CountDownLatch(2);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
            Runnable rollingBack = () -> {
                bothStarted.countDown();
                await(bothStarted);
                try {
                    transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                        insert(1, 100).execute(unitOfWork);
                        throw new IllegalStateException("rollback this thread");
                    });
                } catch (IllegalStateException expected) {
                    // Expected business failure.
                } catch (Throwable unexpected) {
                    failure.compareAndSet(null, unexpected);
                }
            };
            Runnable committing = () -> {
                bothStarted.countDown();
                await(bothStarted);
                try {
                    transactions.execute(TransactionOptions.defaults(), insert(2, 200));
                } catch (Throwable unexpected) {
                    failure.compareAndSet(null, unexpected);
                }
            };

            executor.submit(rollingBack);
            executor.submit(committing);
            executor.shutdown();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "Workers did not finish");
            if (failure.get() != null) {
                throw new AssertionError("Worker failed", failure.get());
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals(1L, TestDatabase.count(dataSource, "ledger"));
        Long id = transactions.execute(TransactionOptions.defaults(), unitOfWork ->
            new JdbcOperations().queryOne(unitOfWork, "SELECT id FROM ledger", rs -> rs.getLong(1))
        );
        assertEquals(Long.valueOf(2L), id);
    }

    @Test
    void eachTransactionGetsItsOwnConnection() {
        ConnectionHolder first = new ConnectionHolder();
        ConnectionHolder second = new ConnectionHolder();

        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            first.connection = unitOfWork.resource(java.sql.Connection.class);
            return null;
        });
        transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
            second.connection = unitOfWork.resource(java.sql.Connection.class);
            return null;
        });

        assertNotSame(first.connection, second.connection);
    }

    @Test
    void expiredTimeoutRejectsFurtherWork() {
        TransactionException failure = assertThrows(TransactionException.class, () ->
            transactions.execute(
                TransactionOptions.builder().timeout(Duration.ofNanos(1)).build(),
                unitOfWork -> {
                    Thread.sleep(5L);
                    return new JdbcOperations().query(unitOfWork, "SELECT id FROM ledger", rs -> rs.getInt(1));
                }
            )
        );

        assertEquals(ErrorCategory.RETRYABLE, failure.getCategory());
    }

    @Test
    void commitAfterRollbackOnlyFails() {
        assertThrows(TransactionException.class, () ->
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                insert(1, 100).execute(unitOfWork);
                unitOfWork.markRollbackOnly();
                unitOfWork.commit();
                return null;
            })
        );

        assertEquals(0L, TestDatabase.count(dataSource, "ledger"));
    }

    private static TransactionWork<Void> insert(int id, int amount) {
        return unitOfWork -> {
            new JdbcOperations().update(
                unitOfWork,
                "INSERT INTO ledger (id, amount) VALUES (?, ?)",
                id,
                amount
            );
            return null;
        };
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while coordinating workers", failure);
        }
    }

    private static final class ConnectionHolder {
        private java.sql.Connection connection;
    }
}
