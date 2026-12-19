package org.kobol_lang.data.hibernate;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Immutable Hibernate startup settings.
 *
 * <p>The same values can come from {@code kobol.toml} or from code. Entity
 * classes are explicit; the adapter never scans the classpath for entities.
 * The password is never included in diagnostics or {@link #toString()}.
 */
public final class HibernateSettings {
    private static final Pattern CLASS_NAME =
        Pattern.compile("[A-Za-z_$][A-Za-z0-9_$]*(\\.[A-Za-z_$][A-Za-z0-9_$]*)*");
    private static final String DEFAULT_UNIT_NAME = "kobol";
    private static final int DEFAULT_FETCH_SIZE = 100;

    private final String unitName;
    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final List<String> entityClassNames;
    private final SchemaAction schemaAction;
    private final boolean showSql;
    private final int fetchSize;
    private final boolean generateStatistics;

    private HibernateSettings(Builder builder) {
        this.unitName = requireText(builder.unitName, "Persistence unit name");
        this.jdbcUrl = requireText(builder.jdbcUrl, "JDBC URL");
        this.username = builder.username;
        this.password = builder.password;
        if (builder.entityClassNames.isEmpty()) {
            throw new IllegalArgumentException("At least one entity class is required");
        }
        this.entityClassNames = Collections.unmodifiableList(
            new ArrayList<String>(builder.entityClassNames)
        );
        this.schemaAction = Objects.requireNonNull(builder.schemaAction, "Schema action is required");
        this.showSql = builder.showSql;
        this.fetchSize = builder.fetchSize;
        this.generateStatistics = builder.generateStatistics;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getUnitName() {
        return unitName;
    }

    public String getJdbcUrl() {
        return jdbcUrl;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public List<String> getEntityClassNames() {
        return entityClassNames;
    }

    public SchemaAction getSchemaAction() {
        return schemaAction;
    }

    public boolean isShowSql() {
        return showSql;
    }

    /** JDBC fetch size for result rows. */
    public int getFetchSize() {
        return fetchSize;
    }

    public boolean isGenerateStatistics() {
        return generateStatistics;
    }

    @Override
    public String toString() {
        return "HibernateSettings{"
            + "unitName='" + unitName + '\''
            + ", entityClassNames=" + entityClassNames
            + ", schemaAction=" + schemaAction
            + ", showSql=" + showSql
            + ", fetchSize=" + fetchSize
            + ", generateStatistics=" + generateStatistics
            + '}';
    }

    private static String requireText(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    /** Schema action owned by Hibernate only for validation in production. */
    public enum SchemaAction {
        NONE,
        VALIDATE,
        UPDATE,
        CREATE,
        CREATE_DROP
    }

    /** Fluent builder for {@link HibernateSettings}. */
    public static final class Builder {
        private String unitName = DEFAULT_UNIT_NAME;
        private String jdbcUrl;
        private String username;
        private String password;
        private final Set<String> entityClassNames = new LinkedHashSet<String>();
        private SchemaAction schemaAction = SchemaAction.VALIDATE;
        private boolean showSql;
        private int fetchSize = DEFAULT_FETCH_SIZE;
        private boolean generateStatistics;

        private Builder() {
        }

        public Builder unitName(String value) {
            this.unitName = requireText(value, "Persistence unit name");
            return this;
        }

        public Builder jdbcUrl(String value) {
            this.jdbcUrl = requireText(value, "JDBC URL");
            return this;
        }

        public Builder credentials(String user, String secret) {
            this.username = user;
            this.password = secret;
            return this;
        }

        public Builder entityClass(Class<?> type) {
            return entityClassName(Objects.requireNonNull(type, "Entity class is required").getName());
        }

        public Builder entityClassName(String name) {
            if (name == null || !CLASS_NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("Invalid entity class name: " + name);
            }
            this.entityClassNames.add(name);
            return this;
        }

        public Builder entityClassNames(Collection<String> names) {
            Objects.requireNonNull(names, "Entity class names are required");
            names.forEach(this::entityClassName);
            return this;
        }

        public Builder schemaAction(SchemaAction value) {
            this.schemaAction = Objects.requireNonNull(value, "Schema action is required");
            return this;
        }

        public Builder showSql(boolean value) {
            this.showSql = value;
            return this;
        }

        public Builder fetchSize(int value) {
            if (value < 1) {
                throw new IllegalArgumentException("Fetch size must be at least 1");
            }
            this.fetchSize = value;
            return this;
        }

        public Builder generateStatistics(boolean value) {
            this.generateStatistics = value;
            return this;
        }

        public HibernateSettings build() {
            return new HibernateSettings(this);
        }
    }
}
