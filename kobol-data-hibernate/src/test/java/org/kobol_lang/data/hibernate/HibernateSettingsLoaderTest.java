package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.ConfigurationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HibernateSettingsLoaderTest {

    @TempDir
    Path tempDirectory;

    @Test
    void loadsTomlAndAppliesEnvironmentOverrides() throws IOException {
        Path file = tempDirectory.resolve("kobol.toml");
        Files.writeString(file, String.join("\n",
            "[data.hibernate]",
            "unit-name = \"orders\"",
            "jdbc-url = \"jdbc:h2:mem:file\"",
            "username = \"file-user\"",
            "password = \"file-secret\"",
            "entity-classes = [\"app.persistence.OrderEntity\"]",
            "schema-action = \"validate\"",
            "show-sql = false",
            "fetch-size = 50",
            "generate-statistics = false"
        ));

        Map<String, String> environment = new HashMap<String, String>();
        environment.put("KOBOL_DATA_HIBERNATE_PASSWORD", "env-secret");
        environment.put("KOBOL_DATA_HIBERNATE_FETCH_SIZE", "250");
        environment.put("KOBOL_DATA_HIBERNATE_GENERATE_STATISTICS", "true");
        environment.put("KOBOL_DATA_HIBERNATE_ENTITY_CLASSES", "a.One,b.Two");

        HibernateSettings settings = HibernateSettingsLoader.load(file, environment);

        assertEquals("orders", settings.getUnitName());
        assertEquals("env-secret", settings.getPassword());
        assertEquals(250, settings.getFetchSize());
        assertTrue(settings.isGenerateStatistics());
        assertEquals(java.util.Arrays.asList("a.One", "b.Two"), settings.getEntityClassNames());
        assertFalse(settings.toString().contains("secret"));
    }

    @Test
    void rejectsMissingFile() {
        ConfigurationException failure = assertThrows(ConfigurationException.class, () ->
            HibernateSettingsLoader.load(tempDirectory.resolve("missing.toml"), Map.of())
        );

        assertTrue(failure.getMessage().contains("missing.toml"));
    }

    @Test
    void rejectsMissingTable() throws IOException {
        Path file = tempDirectory.resolve("kobol.toml");
        Files.writeString(file, "[data.other]\nvalue = 1\n");

        assertThrows(ConfigurationException.class, () ->
            HibernateSettingsLoader.load(file, Map.of())
        );
    }

    @Test
    void rejectsIncompleteSettings() throws IOException {
        Path file = tempDirectory.resolve("kobol.toml");
        Files.writeString(file, "[data.hibernate]\njdbc-url = \"jdbc:h2:mem:x\"\n");

        assertThrows(ConfigurationException.class, () ->
            HibernateSettingsLoader.load(file, Map.of())
        );
    }

    @Test
    void rejectsMalformedToml() throws IOException {
        Path file = tempDirectory.resolve("kobol.toml");
        Files.writeString(file, "[data.hibernate\njdbc-url = 1\n");

        assertThrows(ConfigurationException.class, () ->
            HibernateSettingsLoader.load(file, Map.of())
        );
    }

    @Test
    void rejectsInvalidEnvironmentBoolean() throws IOException {
        Path file = tempDirectory.resolve("kobol.toml");
        Files.writeString(file, String.join("\n",
            "[data.hibernate]",
            "jdbc-url = \"jdbc:h2:mem:x\"",
            "entity-classes = [\"a.One\"]"
        ));

        assertThrows(ConfigurationException.class, () ->
            HibernateSettingsLoader.load(file, Map.of("KOBOL_DATA_HIBERNATE_SHOW_SQL", "maybe"))
        );
    }
}
