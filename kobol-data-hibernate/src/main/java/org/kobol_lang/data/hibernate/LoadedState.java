package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.ConfigurationException;
import org.kobol_lang.data.jpa.FetchPlan;
import org.kobol_lang.data.jpa.JpaErrors;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceUnitUtil;
import jakarta.persistence.metamodel.Attribute;
import jakarta.persistence.metamodel.ManagedType;
import jakarta.persistence.metamodel.PluralAttribute;
import jakarta.persistence.metamodel.SingularAttribute;
import jakarta.persistence.metamodel.Type;

import java.lang.reflect.Field;
import java.lang.reflect.Member;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Rejects an aggregate graph that still contains an uninitialized association.
 *
 * <p>The check runs before the repository returns. It walks only loaded
 * associations, so the work stays bounded by the fetch plan, and it uses
 * identity tracking so a bidirectional graph cannot loop.
 */
final class LoadedState {
    private LoadedState() {
    }

    static void requireLoaded(
        EntityManager entityManager,
        ManagedType<?> type,
        Object entity,
        FetchPlan fetchPlan,
        String operation
    ) {
        PersistenceUnitUtil util = entityManager.getEntityManagerFactory().getPersistenceUnitUtil();
        Set<Object> visited = Collections.newSetFromMap(new IdentityHashMap<Object, Boolean>());
        requireLoaded(util, type, entity, fetchPlan, operation, visited);
    }

    private static void requireLoaded(
        PersistenceUnitUtil util,
        ManagedType<?> type,
        Object entity,
        FetchPlan fetchPlan,
        String operation,
        Set<Object> visited
    ) {
        if (!visited.add(entity)) {
            return;
        }

        for (Attribute<?, ?> attribute : type.getAttributes()) {
            if (!util.isLoaded(entity, attribute.getName())) {
                throw JpaErrors.unloaded(
                    operation,
                    type.getJavaType().getSimpleName(),
                    attribute.getName(),
                    fetchPlan
                );
            }

            Object value = read(attribute.getJavaMember(), entity);
            if (value == null) {
                continue;
            }

            if (attribute instanceof SingularAttribute) {
                Type<?> attributeType = ((SingularAttribute<?, ?>) attribute).getType();
                if (attributeType instanceof ManagedType) {
                    requireLoaded(
                        util,
                        (ManagedType<?>) attributeType,
                        value,
                        fetchPlan,
                        operation,
                        visited
                    );
                }
            } else if (attribute instanceof PluralAttribute) {
                Type<?> elementType = ((PluralAttribute<?, ?, ?>) attribute).getElementType();
                if (elementType instanceof ManagedType) {
                    visitElements(util, (ManagedType<?>) elementType, value, fetchPlan, operation, visited);
                }
            }
        }
    }

    private static void visitElements(
        PersistenceUnitUtil util,
        ManagedType<?> elementType,
        Object value,
        FetchPlan fetchPlan,
        String operation,
        Set<Object> visited
    ) {
        if (value instanceof Map) {
            for (Object element : ((Map<?, ?>) value).values()) {
                requireLoaded(util, elementType, element, fetchPlan, operation, visited);
            }
            return;
        }
        if (value instanceof Collection) {
            for (Object element : (Collection<?>) value) {
                requireLoaded(util, elementType, element, fetchPlan, operation, visited);
            }
            return;
        }
        if (value instanceof Iterable) {
            for (Object element : (Iterable<?>) value) {
                requireLoaded(util, elementType, element, fetchPlan, operation, visited);
            }
            return;
        }
        throw new ConfigurationException(
            "JPA plural attribute is not a collection, map, or iterable",
            operation,
            "Use a standard Jakarta Persistence collection mapping.",
            null
        );
    }

    private static Object read(Member member, Object entity) {
        try {
            if (member instanceof Field) {
                Field field = (Field) member;
                field.setAccessible(true);
                return field.get(entity);
            }
            if (member instanceof Method) {
                Method method = (Method) member;
                method.setAccessible(true);
                return method.invoke(entity);
            }
        } catch (ReflectiveOperationException failure) {
            throw new ConfigurationException(
                "Cannot read JPA attribute during loaded-state check",
                "configure",
                "Use field or property access consistently for the entity mapping.",
                failure
            );
        }
        throw new ConfigurationException(
            "JPA attribute has no field or method access",
            "configure",
            "Use a JPA field or property mapping.",
            null
        );
    }
}
