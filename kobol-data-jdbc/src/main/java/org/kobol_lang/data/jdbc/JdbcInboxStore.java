package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.InboxMessage;
import org.kobol_lang.data.InboxStore;
import org.kobol_lang.data.InboxWork;
import org.kobol_lang.data.TransactionSavepoint;
import org.kobol_lang.data.UnitOfWork;

import java.sql.SQLException;
import java.util.Objects;

/**
 * JDBC inbox store for consumer idempotency.
 *
 * <p>The store inserts the message id and runs the business work in one
 * transaction. A duplicate id is detected through the primary-key constraint,
 * the failed insert is rolled back to a savepoint, and the work is skipped. The
 * caller can then acknowledge the duplicate without aborting its transaction.
 */
public final class JdbcInboxStore implements InboxStore {
    private static final String DEFAULT_TABLE = "kobol_inbox";
    private static final String UNIQUE_VIOLATION = "23505";

    private final JdbcOperations operations = new JdbcOperations();
    private final String table;

    public JdbcInboxStore() {
        this(DEFAULT_TABLE);
    }

    public JdbcInboxStore(String tableName) {
        this.table = SqlIdentifier.require(tableName, "Inbox table");
    }

    @Override
    public boolean apply(UnitOfWork unitOfWork, InboxMessage message, InboxWork work) throws Exception {
        Objects.requireNonNull(message, "Message is required");
        Objects.requireNonNull(work, "Inbox work is required");

        String sql = "INSERT INTO " + table + " ("
            + "message_id, destination, partition_key, payload, content_type, headers,"
            + " received_at, processed_at"
            + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
        long now = System.currentTimeMillis();
        TransactionSavepoint savepoint = unitOfWork.createSavepoint(null);
        try {
            operations.update(
                unitOfWork,
                sql,
                message.getId(),
                message.getDestination(),
                message.getKey(),
                message.getPayload(),
                message.getContentType(),
                OutboxHeaderCodec.encode(message.getHeaders()),
                message.getReceivedAt().toEpochMilli(),
                now
            );
        } catch (RuntimeException failure) {
            if (!isUniqueViolation(failure)) {
                throw failure;
            }
            unitOfWork.rollbackTo(savepoint);
            unitOfWork.releaseSavepoint(savepoint);
            return false;
        }
        unitOfWork.releaseSavepoint(savepoint);
        work.execute(unitOfWork);
        return true;
    }

    private static boolean isUniqueViolation(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof SQLException
                && UNIQUE_VIOLATION.equals(((SQLException) current).getSQLState())) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
