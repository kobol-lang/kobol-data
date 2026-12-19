package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.DataSourceProvider;
import org.kobol_lang.data.OutboxDispatcher;
import org.kobol_lang.data.TransactionRuntime;

/** Plain-language entry points for JDBC-owned Kobol adapters. */
public final class KobolJdbcData {
    private KobolJdbcData() {
    }

    public static TransactionRuntime transactions(DataSourceProvider provider) {
        return new JdbcTransactionManager(provider);
    }

    public static JdbcOperations operations() {
        return new JdbcOperations();
    }

    public static JdbcOutboxStore outbox() {
        return new JdbcOutboxStore();
    }

    public static JdbcInboxStore inbox() {
        return new JdbcInboxStore();
    }

    public static JdbcOutboxRelay relay(
        TransactionRuntime transactions,
        JdbcOutboxStore outbox,
        OutboxDispatcher dispatcher
    ) {
        return new JdbcOutboxRelay(
            transactions,
            outbox,
            dispatcher,
            OutboxRelaySettings.defaults()
        );
    }
}
