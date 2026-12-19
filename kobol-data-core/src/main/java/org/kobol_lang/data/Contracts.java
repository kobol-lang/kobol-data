package org.kobol_lang.data;

import java.util.Objects;

/** Small validation helpers shared by immutable core records. */
final class Contracts {
    private Contracts() {
    }

    static String text(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    static <T> T nonNull(T value, String name) {
        return Objects.requireNonNull(value, name + " is required");
    }

    static long notNegative(long value, String name) {
        if (value < 0L) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return value;
    }

    static int positive(int value, String name) {
        if (value < 1) {
            throw new IllegalArgumentException(name + " must be at least 1");
        }
        return value;
    }
}
