package org.kobol_lang.messaging;

import java.util.Objects;

/** Validation helpers for immutable messaging records. */
final class MessagingContracts {
    private MessagingContracts() {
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
}
