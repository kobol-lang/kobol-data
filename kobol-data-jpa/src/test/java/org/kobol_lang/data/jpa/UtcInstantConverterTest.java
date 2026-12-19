package org.kobol_lang.data.jpa;

import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class UtcInstantConverterTest {

    @Test
    void roundTripsAnInstantWithoutAZoneShift() {
        UtcInstantConverter converter = new UtcInstantConverter();
        Instant source = Instant.parse("2026-01-02T03:04:05.123456Z");

        Timestamp timestamp = converter.convertToDatabaseColumn(source);

        assertEquals(source, converter.convertToEntityAttribute(timestamp));
    }

    @Test
    void keepsNullsNull() {
        UtcInstantConverter converter = new UtcInstantConverter();

        assertNull(converter.convertToDatabaseColumn(null));
        assertNull(converter.convertToEntityAttribute(null));
    }
}
