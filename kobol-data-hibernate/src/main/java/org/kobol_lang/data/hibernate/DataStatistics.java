package org.kobol_lang.data.hibernate;

/** Immutable snapshot of Hibernate runtime counters. */
public final class DataStatistics {
    private final long prepareStatementCount;
    private final long entityLoadCount;
    private final long collectionFetchCount;
    private final long queryExecutionCount;
    private final long flushCount;
    private final long transactionCount;

    DataStatistics(
        long prepareStatementCount,
        long entityLoadCount,
        long collectionFetchCount,
        long queryExecutionCount,
        long flushCount,
        long transactionCount
    ) {
        this.prepareStatementCount = prepareStatementCount;
        this.entityLoadCount = entityLoadCount;
        this.collectionFetchCount = collectionFetchCount;
        this.queryExecutionCount = queryExecutionCount;
        this.flushCount = flushCount;
        this.transactionCount = transactionCount;
    }

    /** Number of JDBC prepared statements opened since the last reset. */
    public long getPrepareStatementCount() {
        return prepareStatementCount;
    }

    public long getEntityLoadCount() {
        return entityLoadCount;
    }

    /** Number of collection fetches. A value near the row count signals N+1. */
    public long getCollectionFetchCount() {
        return collectionFetchCount;
    }

    public long getQueryExecutionCount() {
        return queryExecutionCount;
    }

    public long getFlushCount() {
        return flushCount;
    }

    public long getTransactionCount() {
        return transactionCount;
    }

    @Override
    public String toString() {
        return "DataStatistics{"
            + "prepareStatementCount=" + prepareStatementCount
            + ", entityLoadCount=" + entityLoadCount
            + ", collectionFetchCount=" + collectionFetchCount
            + ", queryExecutionCount=" + queryExecutionCount
            + ", flushCount=" + flushCount
            + ", transactionCount=" + transactionCount
            + '}';
    }
}
