package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.jpa.FetchPlan;
import jakarta.persistence.EntityGraph;
import jakarta.persistence.EntityManager;
import jakarta.persistence.Graph;
import jakarta.persistence.Subgraph;
import jakarta.persistence.metamodel.Attribute;
import jakarta.persistence.metamodel.EntityType;
import jakarta.persistence.metamodel.ManagedType;
import jakarta.persistence.metamodel.PluralAttribute;
import jakarta.persistence.metamodel.SingularAttribute;
import jakarta.persistence.metamodel.Type;

import java.util.LinkedHashMap;
import java.util.Map;

/** Validates fetch paths and converts them to a Jakarta Persistence entity graph. */
final class FetchPlans {
    private FetchPlans() {
    }

    /**
     * Checks every path against the entity metamodel.
     *
     * @return {@code true} when the plan fetches at least one collection
     */
    static boolean validate(EntityType<?> root, FetchPlan fetchPlan) {
        boolean hasCollection = false;

        for (String path : fetchPlan.getAttributePaths()) {
            ManagedType<?> current = root;
            String[] parts = path.split("\\.");
            for (int index = 0; index < parts.length; index++) {
                Attribute<?, ?> attribute = attribute(current, parts[index]);
                if (attribute == null) {
                    throw new ConfigurationException(
                        "Fetch path '" + path + "' does not exist on " + root.getName(),
                        "configure",
                        "Correct the FetchPlan attribute path.",
                        null
                    );
                }

                boolean last = index == parts.length - 1;
                if (attribute instanceof PluralAttribute) {
                    hasCollection = true;
                    if (!last) {
                        current = managed(
                            ((PluralAttribute<?, ?, ?>) attribute).getElementType(),
                            path,
                            attribute.getName()
                        );
                    }
                } else if (attribute instanceof SingularAttribute && !last) {
                    current = managed(
                        ((SingularAttribute<?, ?>) attribute).getType(),
                        path,
                        attribute.getName()
                    );
                }
            }
        }

        return hasCollection;
    }

    static <T> EntityGraph<T> graph(EntityManager entityManager, Class<T> entityType, FetchPlan fetchPlan) {
        EntityGraph<T> graph = entityManager.createEntityGraph(entityType);
        PathNode root = new PathNode();
        for (String path : fetchPlan.getAttributePaths()) {
            root.add(path);
        }
        apply(graph, root);
        return graph;
    }

    private static void apply(Graph<?> graph, PathNode node) {
        for (Map.Entry<String, PathNode> entry : node.children.entrySet()) {
            PathNode child = entry.getValue();
            if (child.children.isEmpty()) {
                graph.addAttributeNodes(entry.getKey());
            } else {
                Subgraph<?> subgraph = graph.addSubgraph(entry.getKey());
                apply(subgraph, child);
            }
        }
    }

    private static Attribute<?, ?> attribute(ManagedType<?> type, String name) {
        try {
            return type.getAttribute(name);
        } catch (IllegalArgumentException missing) {
            return null;
        }
    }

    private static ManagedType<?> managed(Type<?> type, String path, String attribute) {
        if (!(type instanceof ManagedType)) {
            throw new ConfigurationException(
                "Fetch path '" + path + "' traverses basic attribute '" + attribute + "'",
                "configure",
                "Only entity or embeddable attributes can be traversed in a FetchPlan.",
                null
            );
        }
        return (ManagedType<?>) type;
    }

    private static final class PathNode {
        private final Map<String, PathNode> children = new LinkedHashMap<String, PathNode>();

        private void add(String path) {
            PathNode current = this;
            for (String part : path.split("\\.")) {
                current = current.children.computeIfAbsent(part, ignored -> new PathNode());
            }
        }
    }
}
