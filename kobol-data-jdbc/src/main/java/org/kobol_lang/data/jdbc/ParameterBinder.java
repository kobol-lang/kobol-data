package org.kobol_lang.data.jdbc;

import java.sql.PreparedStatement;
import java.sql.SQLException;

/** Binds typed values to a prepared statement. Never builds SQL text. */
final class ParameterBinder {
    private ParameterBinder() {
    }

    static void bind(PreparedStatement statement, Object[] values) throws SQLException {
        Object[] parameters = values == null ? new Object[0] : values;
        for (int index = 0; index < parameters.length; index++) {
            bindOne(statement, index + 1, parameters[index]);
        }
    }

    private static void bindOne(PreparedStatement statement, int index, Object value) throws SQLException {
        if (value == null) {
            statement.setObject(index, null);
        } else if (value instanceof String) {
            statement.setString(index, (String) value);
        } else if (value instanceof Integer) {
            statement.setInt(index, ((Integer) value).intValue());
        } else if (value instanceof Long) {
            statement.setLong(index, ((Long) value).longValue());
        } else if (value instanceof Short) {
            statement.setShort(index, ((Short) value).shortValue());
        } else if (value instanceof Byte) {
            statement.setByte(index, ((Byte) value).byteValue());
        } else if (value instanceof Boolean) {
            statement.setBoolean(index, ((Boolean) value).booleanValue());
        } else if (value instanceof Double) {
            statement.setDouble(index, ((Double) value).doubleValue());
        } else if (value instanceof Float) {
            statement.setFloat(index, ((Float) value).floatValue());
        } else if (value instanceof java.math.BigDecimal) {
            statement.setBigDecimal(index, (java.math.BigDecimal) value);
        } else if (value instanceof java.math.BigInteger) {
            statement.setBigDecimal(index, new java.math.BigDecimal((java.math.BigInteger) value));
        } else if (value instanceof byte[]) {
            statement.setBytes(index, (byte[]) value);
        } else if (value instanceof java.sql.Timestamp) {
            statement.setTimestamp(index, (java.sql.Timestamp) value);
        } else if (value instanceof java.sql.Date) {
            statement.setDate(index, (java.sql.Date) value);
        } else if (value instanceof java.sql.Time) {
            statement.setTime(index, (java.sql.Time) value);
        } else if (value instanceof java.util.Date) {
            statement.setTimestamp(index, new java.sql.Timestamp(((java.util.Date) value).getTime()));
        } else if (value instanceof java.time.Instant) {
            statement.setTimestamp(index, java.sql.Timestamp.from((java.time.Instant) value));
        } else if (value instanceof java.time.LocalDate) {
            statement.setDate(index, java.sql.Date.valueOf((java.time.LocalDate) value));
        } else if (value instanceof java.time.LocalDateTime) {
            statement.setTimestamp(index, java.sql.Timestamp.valueOf((java.time.LocalDateTime) value));
        } else if (value instanceof java.time.OffsetDateTime) {
            statement.setTimestamp(index, java.sql.Timestamp.from(((java.time.OffsetDateTime) value).toInstant()));
        } else if (value instanceof java.util.UUID) {
            statement.setObject(index, value);
        } else if (value instanceof Enum<?>) {
            statement.setString(index, ((Enum<?>) value).name());
        } else if (value instanceof Character) {
            statement.setString(index, value.toString());
        } else {
            statement.setObject(index, value);
        }
    }
}
