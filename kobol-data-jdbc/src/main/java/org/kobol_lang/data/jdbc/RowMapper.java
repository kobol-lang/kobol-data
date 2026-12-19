package org.kobol_lang.data.jdbc;

import java.sql.ResultSet;
import java.sql.SQLException;

/** Maps the current result-set row to one typed value. */
@FunctionalInterface
public interface RowMapper<T> {

    T map(ResultSet resultSet) throws SQLException;
}
