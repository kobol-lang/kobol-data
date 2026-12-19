package org.kobol_lang.data;

/** Immutable offset and bounded page size. */
public final class PageRequest {

    /** Largest page a single request may ask for. */
    public static final int MAX_LIMIT = 1000;

    private final long offset;
    private final int limit;

    private PageRequest(long offset, int limit) {
        this.offset = Contracts.notNegative(offset, "Offset");
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("Limit must be between 1 and " + MAX_LIMIT);
        }
        this.limit = limit;
    }

    public static PageRequest of(long offset, int limit) {
        return new PageRequest(offset, limit);
    }

    public static PageRequest first(int limit) {
        return new PageRequest(0L, limit);
    }

    public long getOffset() {
        return offset;
    }

    public int getLimit() {
        return limit;
    }
}
