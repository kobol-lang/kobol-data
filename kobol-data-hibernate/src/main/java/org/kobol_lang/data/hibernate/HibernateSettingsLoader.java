package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.ConfigurationException;
import org.tomlj.Toml;
import org.tomlj.TomlArray;
import org.tomlj.TomlParseError;
import org.tomlj.TomlParseResult;
import org.tomlj.TomlTable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Loads {@link HibernateSettings} from {@code kobol.toml} with environment overrides.
 *
 * <p>The expected table is:
 *
 * <pre>{@code
 * [data.hibernate]
 * jdbc-url = "jdbc:postgresql://localhost:5432/app"
 * username = "app"
 * password = "secret"
 * entity-classes = ["app.persistence.OrderEntity"]
 * schema-action = "validate"
 * show-sql = false
 * fetch-size = 100
 * generate-statistics = false
 * }</pre>
 *
 * <p>Environment keys use the prefix {@code KOBOL_DATA_HIBERNATE_}. An
 * environment value always wins. Diagnostics name the file and the key, never
 * the value.
 */
public final class HibernateSettingsLoader {
    private static final String TABLE = "data.hibernate";
    private static final String PREFIX = "KOBOL_DATA_HIBERNATE_";

    private HibernateSettingsLoader() {
    }

    public static HibernateSettings load(Path path) {
        return load(path, System.getenv());
    }

    public static HibernateSettings load(Path path, Map<String, String> environment) {
        if (path == null) {
            throw new ConfigurationException(
                "kobol.toml path is required",
                "configure",
                "Pass the path to the project kobol.toml.",
                null
            );
        }
        if (!Files.isRegularFile(path)) {
            throw new ConfigurationException(
                "kobol.toml was not found at " + path,
                "configure",
                "Create kobol.toml or correct the configured path.",
                null
            );
        }

        TomlParseResult document;
        try {
            document = Toml.parse(path);
        } catch (IOException failure) {
            throw new ConfigurationException(
                "kobol.toml could not be read",
                "configure",
                "Check that the file is readable.",
                failure
            );
        }

        if (document.hasErrors()) {
            TomlParseError error = document.errors().get(0);
            throw new ConfigurationException(
                "kobol.toml is invalid near " + error.position(),
                "configure",
                "Fix the TOML syntax before starting Hibernate.",
                null
            );
        }

        TomlTable table = document.getTable(TABLE);
        if (table == null) {
            throw new ConfigurationException(
                "kobol.toml has no [" + TABLE + "] table",
                "configure",
                "Add the [data.hibernate] table with jdbc-url and entity-classes.",
                null
            );
        }

        HibernateSettings.Builder builder = HibernateSettings.builder();
        builder.unitName(value(table, environment, "unit-name", "UNIT_NAME", "kobol"));
        builder.jdbcUrl(value(table, environment, "jdbc-url", "JDBC_URL", null));
        builder.credentials(
            value(table, environment, "username", "USERNAME", null),
            value(table, environment, "password", "PASSWORD", null)
        );
        builder.entityClassNames(entityClasses(table, environment));
        builder.schemaAction(schemaAction(value(table, environment, "schema-action", "SCHEMA_ACTION", "validate")));
        builder.showSql(booleanValue(table, environment, "show-sql", "SHOW_SQL", false));
        builder.fetchSize(intValue(table, environment, "fetch-size", "FETCH_SIZE", 100));
        builder.generateStatistics(
            booleanValue(table, environment, "generate-statistics", "GENERATE_STATISTICS", false)
        );
        try {
            return builder.build();
        } catch (IllegalArgumentException failure) {
            throw new ConfigurationException(
                "data.hibernate is incomplete: " + failure.getMessage(),
                "configure",
                "Fill jdbc-url and at least one entity class in kobol.toml.",
                failure
            );
        }
    }

    private static List<String> entityClasses(TomlTable table, Map<String, String> environment) {
        String override = environment.get(PREFIX + "ENTITY_CLASSES");
        if (override != null) {
            List<String> names = new ArrayList<String>();
            for (String part : override.split(",")) {
                String name = part.trim();
                if (!name.isEmpty()) {
                    names.add(name);
                }
            }
            return names;
        }

        TomlArray array = table.getArray("entity-classes");
        if (array == null) {
            return Collections.emptyList();
        }

        List<String> names = new ArrayList<String>(array.size());
        for (int index = 0; index < array.size(); index++) {
            String name = array.getString(index);
            if (name == null) {
                throw new ConfigurationException(
                    "data.hibernate.entity-classes must contain only strings",
                    "configure",
                    "Fix the entity-classes array in kobol.toml.",
                    null
                );
            }
            names.add(name);
        }
        return names;
    }

    private static String value(
        TomlTable table,
        Map<String, String> environment,
        String key,
        String environmentKey,
        String fallback
    ) {
        String override = environment.get(PREFIX + environmentKey);
        if (override != null) {
            return override;
        }
        String value = table.getString(key);
        return value == null ? fallback : value;
    }

    private static boolean booleanValue(
        TomlTable table,
        Map<String, String> environment,
        String key,
        String environmentKey,
        boolean fallback
    ) {
        String override = environment.get(PREFIX + environmentKey);
        if (override != null) {
            return strictBoolean(override, key);
        }
        Boolean value = table.getBoolean(key);
        return value == null ? fallback : value.booleanValue();
    }

    private static int intValue(
        TomlTable table,
        Map<String, String> environment,
        String key,
        String environmentKey,
        int fallback
    ) {
        String override = environment.get(PREFIX + environmentKey);
        if (override != null) {
            try {
                return Integer.parseInt(override.trim());
            } catch (NumberFormatException failure) {
                throw new ConfigurationException(
                    "Environment override for data.hibernate." + key + " is not an integer",
                    "configure",
                    "Set the environment value to a whole number.",
                    failure
                );
            }
        }
        Long value = table.getLong(key);
        if (value == null) {
            return fallback;
        }
        if (value.longValue() > Integer.MAX_VALUE || value.longValue() < Integer.MIN_VALUE) {
            throw new ConfigurationException(
                "data.hibernate." + key + " is outside the integer range",
                "configure",
                "Choose a smaller fetch size.",
                null
            );
        }
        return value.intValue();
    }

    private static boolean strictBoolean(String value, String key) {
        if ("true".equalsIgnoreCase(value.trim())) {
            return true;
        }
        if ("false".equalsIgnoreCase(value.trim())) {
            return false;
        }
        throw new ConfigurationException(
            "Environment override for data.hibernate." + key + " is not true or false",
            "configure",
            "Set the environment value to true or false.",
            null
        );
    }

    private static HibernateSettings.SchemaAction schemaAction(String value) {
        try {
            return HibernateSettings.SchemaAction.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException failure) {
            throw new ConfigurationException(
                "data.hibernate.schema-action is not a known action",
                "configure",
                "Use none, validate, update, create, or create-drop.",
                failure
            );
        }
    }
}
