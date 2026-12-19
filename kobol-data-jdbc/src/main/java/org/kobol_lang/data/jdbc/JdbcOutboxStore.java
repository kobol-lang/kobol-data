package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.Failure;
import org.kobol_lang.data.OutboxLease;
import org.kobol_lang.data.OutboxMessage;
import org.kobol_lang.data.OutboxStore;
import org.kobol_lang.data.UnitOfWork;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * JDBC transactional outbox store.
 *
 * <p>The store owns no connection. Every operation joins the caller's unit of
 * work, so a business write and its outbox append commit or roll back together.
 * The table name is validated before it enters statement text.
 */
public final class JdbcOutboxStore implements OutboxStore {
    private static final int MAX_FAILURE_MESSAGE = 1024;

    private final JdbcOperations operations = new JdbcOperations();
    private final OutboxStoreSettings settings;
    private final String table;

    public JdbcOutboxStore() {
        this(OutboxStoreSettings.defaults());
    }

    public JdbcOutboxStore(OutboxStoreSettings settings) {
        this.settings = Objects.requireNonNull(settings, "Outbox store settings are required");
        this.table = settings.getTableName();
    }

    @Override
    public void append(UnitOfWork unitOfWork, OutboxMessage message) {
        Objects.requireNonNull(message, "Message is required");
        String sql = "INSERT INTO " + table + " ("
            + "message_id, destination, partition_key, payload, content_type, headers, "
            + "occurred_at, correlation_id, causation_id, aggregate_type, aggregate_id, "
            + "aggregate_version, status, attempts, available_at"
            + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?)";
        operations.update(
            unitOfWork,
            sql,
            message.getId(),
            message.getDestination(),
            message.getKey(),
            message.getPayload(),
            message.getContentType(),
            OutboxHeaderCodec.encode(message.getHeaders()),
            message.getOccurredAt().toEpochMilli(),
            message.getCorrelationId(),
            message.getCausationId(),
            message.getAggregateType(),
            message.getAggregateId(),
            message.getAggregateVersion(),
            System.currentTimeMillis()
        );
    }

    @Override
    public List<OutboxLease> lease(UnitOfWork unitOfWork, int limit, Duration leaseTime) {
        if (limit < 1) {
            throw new IllegalArgumentException("Lease limit must be at least 1");
        }
        long now = System.currentTimeMillis();
        long expiresAt = add(now, requirePositive(leaseTime, "Lease time"));

        String candidates = "SELECT o.message_id FROM " + table + " o"
            + " WHERE (o.status = 'PENDING'"
            + " OR (o.status = 'LEASED' AND o.lease_expires_at < ?))"
            + " AND o.available_at <= ?"
            + " AND (o.partition_key IS NULL OR NOT EXISTS ("
            + "   SELECT 1 FROM " + table + " p"
            + "   WHERE p.partition_key = o.partition_key"
            + "     AND p.seq_no < o.seq_no"
            + "     AND p.status IN ('PENDING', 'LEASED')"
            + " ))"
            + " ORDER BY o.seq_no"
            + " LIMIT ?";

        List<String> ids = operations.query(
            unitOfWork,
            candidates,
            resultSet -> resultSet.getString(1),
            now,
            now,
            limit
        );

        String claim = "UPDATE " + table + " SET"
            + " status = 'LEASED', lease_id = ?, lease_expires_at = ?, attempts = attempts + 1"
            + " WHERE message_id = ?"
            + " AND (status = 'PENDING' OR (status = 'LEASED' AND lease_expires_at < ?))"
            + " AND available_at <= ?"
            + " AND (partition_key IS NULL OR NOT EXISTS ("
            + "   SELECT 1 FROM " + table + " p"
            + "   WHERE p.partition_key = " + table + ".partition_key"
            + "     AND p.seq_no < " + table + ".seq_no"
            + "     AND p.status IN ('PENDING', 'LEASED')"
            + " ))";

        List<OutboxLease> leases = new ArrayList<OutboxLease>(ids.size());
        for (String id : ids) {
            String leaseId = UUID.randomUUID().toString();
            int claimed = operations.update(unitOfWork, claim, leaseId, expiresAt, id, now, now);
            if (claimed == 1) {
                leases.add(load(unitOfWork, id, leaseId, expiresAt));
            }
        }
        return leases;
    }

    @Override
    public boolean heartbeat(UnitOfWork unitOfWork, OutboxLease lease, Duration leaseTime) {
        Objects.requireNonNull(lease, "Lease is required");
        long now = System.currentTimeMillis();
        long expiresAt = add(now, requirePositive(leaseTime, "Lease time"));
        String sql = "UPDATE " + table + " SET lease_expires_at = ?"
            + " WHERE message_id = ? AND lease_id = ? AND status = 'LEASED'"
            + " AND lease_expires_at > ?";
        return operations.update(
            unitOfWork,
            sql,
            expiresAt,
            lease.getMessage().getId(),
            lease.getLeaseId(),
            now
        ) == 1;
    }

    @Override
    public boolean complete(UnitOfWork unitOfWork, OutboxLease lease) {
        Objects.requireNonNull(lease, "Lease is required");
        String sql = "UPDATE " + table + " SET"
            + " status = 'COMPLETED', completed_at = ?, lease_id = NULL, lease_expires_at = NULL"
            + " WHERE message_id = ? AND lease_id = ? AND status = 'LEASED'";
        return operations.update(
            unitOfWork,
            sql,
            System.currentTimeMillis(),
            lease.getMessage().getId(),
            lease.getLeaseId()
        ) == 1;
    }

    @Override
    public boolean fail(UnitOfWork unitOfWork, OutboxLease lease, Failure failure) {
        Objects.requireNonNull(lease, "Lease is required");
        Objects.requireNonNull(failure, "Failure is required");
        long now = System.currentTimeMillis();
        boolean retry = failure.isRetryable() && lease.getAttempts() < settings.getMaxAttempts();
        String status = retry ? "PENDING" : "DEAD_LETTER";
        long availableAt = retry ? add(now, retryDelay(lease.getAttempts())) : now;

        String sql = "UPDATE " + table + " SET"
            + " status = ?, available_at = ?, lease_id = NULL, lease_expires_at = NULL,"
            + " last_failure_category = ?, last_failure_message = ?, last_failure_at = ?"
            + " WHERE message_id = ? AND lease_id = ? AND status = 'LEASED'";
        return operations.update(
            unitOfWork,
            sql,
            status,
            availableAt,
            failure.getCategory().name(),
            truncate(failure.getMessage()),
            failure.getOccurredAt().toEpochMilli(),
            lease.getMessage().getId(),
            lease.getLeaseId()
        ) == 1;
    }

    @Override
    public boolean replay(UnitOfWork unitOfWork, String messageId) {
        if (messageId == null || messageId.trim().isEmpty()) {
            throw new IllegalArgumentException("Message id is required");
        }
        String sql = "UPDATE " + table + " SET"
            + " status = 'PENDING', attempts = 0, available_at = ?,"
            + " lease_id = NULL, lease_expires_at = NULL,"
            + " last_failure_category = NULL, last_failure_message = NULL, last_failure_at = NULL"
            + " WHERE message_id = ? AND status = 'DEAD_LETTER'";
        return operations.update(unitOfWork, sql, System.currentTimeMillis(), messageId) == 1;
    }

    private OutboxLease load(UnitOfWork unitOfWork, String id, String leaseId, long expiresAt) {
        String sql = "SELECT message_id, destination, partition_key, payload, content_type, headers,"
            + " occurred_at, correlation_id, causation_id, aggregate_type, aggregate_id,"
            + " aggregate_version, attempts"
            + " FROM " + table + " WHERE message_id = ?";
        return operations.queryOne(
            unitOfWork,
            sql,
            resultSet -> {
                OutboxMessage message = message(resultSet);
                return new OutboxLease(
                    message,
                    leaseId,
                    Instant.ofEpochMilli(expiresAt),
                    resultSet.getInt("attempts")
                );
            },
            id
        );
    }

    private static OutboxMessage message(ResultSet resultSet) throws SQLException {
        long aggregateVersion = resultSet.getLong("aggregate_version");
        return OutboxMessage.builder(
                resultSet.getString("message_id"),
                resultSet.getString("destination"),
                resultSet.getBytes("payload"),
                Instant.ofEpochMilli(resultSet.getLong("occurred_at"))
            )
            .key(resultSet.getString("partition_key"))
            .contentType(resultSet.getString("content_type"))
            .headers(OutboxHeaderCodec.decode(resultSet.getString("headers")))
            .correlationId(resultSet.getString("correlation_id"))
            .causationId(resultSet.getString("causation_id"))
            .aggregate(
                resultSet.getString("aggregate_type"),
                resultSet.getString("aggregate_id"),
                aggregateVersion
            )
            .build();
    }

    private Duration retryDelay(int attempts) {
        long base = settings.getRetryDelay().toMillis();
        long maximum = settings.getMaxRetryDelay().toMillis();
        long delay = base;
        int exponent = Math.max(0, Math.min(attempts - 1, 20));
        for (int index = 0; index < exponent; index++) {
            if (delay >= maximum / 2L) {
                return Duration.ofMillis(maximum);
            }
            delay *= 2L;
        }
        return Duration.ofMillis(Math.min(delay, maximum));
    }

    private static String truncate(String value) {
        if (value == null) {
            return "";
        }
        return value.length() <= MAX_FAILURE_MESSAGE
            ? value
            : value.substring(0, MAX_FAILURE_MESSAGE);
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name + " is required");
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private static long add(long now, Duration duration) {
        long millis;
        try {
            millis = duration.toMillis();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
        return now > Long.MAX_VALUE - millis ? Long.MAX_VALUE : now + millis;
    }
}
