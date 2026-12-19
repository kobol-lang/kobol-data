package org.kobol_lang.data;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Immutable page of results with the total row count. */
public final class Page<T> {
    private final List<T> items;
    private final long offset;
    private final int limit;
    private final long total;

    public Page(List<T> items, long offset, int limit, long total) {
        Contracts.nonNull(items, "Items");
        this.offset = Contracts.notNegative(offset, "Offset");
        this.limit = Contracts.positive(limit, "Limit");
        this.total = Contracts.notNegative(total, "Total");
        this.items = Collections.unmodifiableList(new ArrayList<T>(items));
    }

    public static <T> Page<T> empty(PageRequest request) {
        return new Page<T>(Collections.<T>emptyList(), request.getOffset(), request.getLimit(), 0L);
    }

    public List<T> getItems() {
        return items;
    }

    public long getOffset() {
        return offset;
    }

    public int getLimit() {
        return limit;
    }

    public long getTotal() {
        return total;
    }

    public long getTotalPages() {
        if (total == 0L) {
            return 0L;
        }
        return (total + limit - 1L) / limit;
    }

    public boolean hasNext() {
        return offset + items.size() < total;
    }

    public boolean hasPrevious() {
        return offset > 0L;
    }
}
