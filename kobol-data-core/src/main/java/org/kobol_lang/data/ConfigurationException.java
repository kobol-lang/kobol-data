package org.kobol_lang.data;

/** Failure caused by an invalid datasource, pool, or adapter setting. */
public class ConfigurationException extends KobolDataException {
    private static final long serialVersionUID = 1L;

    public ConfigurationException(String message, String operation, String remediation, Throwable cause) {
        super(message, operation, "configuration", ErrorCategory.CONFIGURATION, remediation, cause);
    }
}
