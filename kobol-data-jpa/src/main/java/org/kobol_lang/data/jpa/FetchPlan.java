package org.kobol_lang.data.jpa;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Explicit set of entity attribute paths to fetch before a repository returns.
 *
 * <p>A path uses Java attribute names and may be nested, for example
 * {@code lines} or {@code customer.address}. The JPA adapter turns each path
 * into an entity graph. An empty plan is valid for an aggregate with no lazy
 * associations.
 */
public final class FetchPlan {
    private static final Pattern ATTRIBUTE_PATH =
        Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)*");
    private static final FetchPlan EMPTY = new FetchPlan(Collections.<String>emptyList());

    private final List<String> attributePaths;

    private FetchPlan(Collection<String> paths) {
        Objects.requireNonNull(paths, "Fetch paths are required");
        Set<String> unique = new LinkedHashSet<String>();
        for (String path : paths) {
            if (path == null || !ATTRIBUTE_PATH.matcher(path).matches()) {
                throw new IllegalArgumentException("Invalid fetch path: " + path);
            }
            unique.add(path);
        }
        this.attributePaths = Collections.unmodifiableList(new ArrayList<String>(unique));
    }

    /** Plan that fetches no association. */
    public static FetchPlan none() {
        return EMPTY;
    }

    public static FetchPlan of(String... paths) {
        Objects.requireNonNull(paths, "Fetch paths are required");
        return new FetchPlan(Arrays.asList(paths));
    }

    public static FetchPlan of(Collection<String> paths) {
        return new FetchPlan(paths);
    }

    /** Returns a new plan with one more attribute path. */
    public FetchPlan with(String path) {
        List<String> paths = new ArrayList<String>(attributePaths);
        paths.add(path);
        return new FetchPlan(paths);
    }

    public List<String> getAttributePaths() {
        return attributePaths;
    }

    public boolean isEmpty() {
        return attributePaths.isEmpty();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof FetchPlan && attributePaths.equals(((FetchPlan) other).attributePaths);
    }

    @Override
    public int hashCode() {
        return attributePaths.hashCode();
    }

    @Override
    public String toString() {
        return "FetchPlan" + attributePaths;
    }
}
