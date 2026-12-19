package org.kobol_lang.data;

/** A named savepoint created inside the active transaction. */
public interface TransactionSavepoint {

    /** Stable savepoint name. */
    String name();
}
