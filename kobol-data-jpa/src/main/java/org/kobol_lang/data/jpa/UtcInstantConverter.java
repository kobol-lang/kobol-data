package org.kobol_lang.data.jpa;

import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;

import java.sql.Timestamp;
import java.time.Instant;

/**
 * Maps {@link Instant} to a UTC {@link Timestamp}.
 *
 * <p>Both conversions use the epoch offset, so a database session time zone
 * cannot shift the stored instant. The converter keeps the mapping Java-only
 * and provider-neutral.
 */
@Converter
public final class UtcInstantConverter implements AttributeConverter<Instant, Timestamp> {

    @Override
    public Timestamp convertToDatabaseColumn(Instant value) {
        return value == null ? null : Timestamp.from(value);
    }

    @Override
    public Instant convertToEntityAttribute(Timestamp value) {
        return value == null ? null : value.toInstant();
    }
}
