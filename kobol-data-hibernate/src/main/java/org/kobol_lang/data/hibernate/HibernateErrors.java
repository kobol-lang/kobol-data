package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.data.jpa.JpaErrors;
import org.hibernate.StaleStateException;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Hibernate-specific error classification.
 *
 * <p>Hibernate reports a lost optimistic lock as
 * {@link StaleStateException} at flush and may wrap it later. That type is not
 * a Jakarta Persistence type, so the mapping stays in this module and the JPA
 * contract module stays provider-neutral.
 */
final class HibernateErrors {
    private static final int MAX_CAUSE_DEPTH = 32;

    private HibernateErrors() {
    }

    static KobolDataException repository(String operation, Throwable cause) {
        return isStale(cause)
            ? JpaErrors.optimisticLock(operation, cause)
            : JpaErrors.repository(operation, cause);
    }

    static KobolDataException transaction(String operation, Throwable cause) {
        return isStale(cause)
            ? JpaErrors.optimisticLock(operation, cause)
            : JpaErrors.transaction(operation, cause);
    }

    static boolean isStale(Throwable cause) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
        Throwable current = cause;
        int depth = 0;

        while (current != null && depth < MAX_CAUSE_DEPTH && seen.add(current)) {
            if (current instanceof StaleStateException) {
                return true;
            }
            current = current.getCause();
            depth++;
        }
        return false;
    }
}
