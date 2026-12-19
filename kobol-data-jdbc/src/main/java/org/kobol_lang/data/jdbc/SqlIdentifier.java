package org.kobol_lang.data.jdbc;

import java.util.regex.Pattern;

/** Validates a caller-supplied SQL identifier before it enters statement text. */
final class SqlIdentifier {
    private static final Pattern SAFE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    private SqlIdentifier() {
    }

    static String require(String value, String name) {
        if (value == null || !SAFE.matcher(value).matches()) {
            throw new IllegalArgumentException(
                name + " must match [A-Za-z_][A-Za-z0-9_]*"
            );
        }
        return value;
    }
}
