package org.kobol_lang.data;

/** Database isolation level expressed without vendor constants. */
public enum IsolationLevel {

    /** Keep the datasource default. */
    DEFAULT,

    READ_UNCOMMITTED,

    READ_COMMITTED,

    REPEATABLE_READ,

    SERIALIZABLE
}
