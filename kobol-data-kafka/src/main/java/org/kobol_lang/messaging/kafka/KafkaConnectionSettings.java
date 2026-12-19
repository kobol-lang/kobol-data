package org.kobol_lang.messaging.kafka;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Broker connection settings shared by the Kafka publisher and consumer.
 *
 * <p>{@code overrides} carries security and tuning properties such as
 * {@code security.protocol} or {@code ssl.*}. Properties that the adapter owns
 * are rejected so producer idempotence, acknowledgements, consumer groups, and
 * offset commits cannot be silently weakened.
 */
public final class KafkaConnectionSettings {
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_CLIENT_ID = "kobol-data";

    private static final Set<String> MANAGED = Collections.unmodifiableSet(
        new LinkedHashSet<String>(java.util.Arrays.asList(
            "bootstrap.servers",
            "client.id",
            "enable.idempotence",
            "acks",
            "retries",
            "max.in.flight.requests.per.connection",
            "key.serializer",
            "value.serializer",
            "key.deserializer",
            "value.deserializer",
            "group.id",
            "enable.auto.commit",
            "auto.offset.reset",
            "isolation.level",
            "partition.assignment.strategy",
            "transactional.id",
            "delivery.timeout.ms",
            "request.timeout.ms",
            "max.block.ms",
            "linger.ms",
            "batch.size",
            "max.poll.records"
        ))
    );

    private final String bootstrapServers;
    private final String clientId;
    private final Map<String, String> overrides;

    private KafkaConnectionSettings(Builder builder) {
        this.bootstrapServers = text(builder.bootstrapServers, "Bootstrap servers");
        this.clientId = text(builder.clientId, "Client id");
        this.overrides = frozenOverrides(builder.overrides);
    }

    public static Builder builder(String bootstrapServers) {
        return new Builder(bootstrapServers);
    }

    public static Builder builder() {
        return new Builder(DEFAULT_BOOTSTRAP_SERVERS);
    }

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public String getClientId() {
        return clientId;
    }

    public Map<String, String> getOverrides() {
        return overrides;
    }

    Map<String, Object> baseProperties() {
        Map<String, Object> properties = new LinkedHashMap<String, Object>();
        properties.put("bootstrap.servers", bootstrapServers);
        properties.put("client.id", clientId);
        properties.putAll(overrides);
        return properties;
    }

    private static Map<String, String> frozenOverrides(Map<String, String> values) {
        if (values == null || values.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> copy = new LinkedHashMap<String, String>();
        for (Map.Entry<String, String> entry : values.entrySet()) {
            String key = text(entry.getKey(), "Override key");
            if (MANAGED.contains(key)) {
                throw new IllegalArgumentException(
                    "Kafka override '" + key + "' is owned by the adapter and cannot be changed"
                );
            }
            copy.put(key, text(entry.getValue(), "Override value for " + key));
        }
        return Collections.unmodifiableMap(copy);
    }

    private static String text(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    /** Fluent builder for {@link KafkaConnectionSettings}. */
    public static final class Builder {
        private final String bootstrapServers;
        private String clientId = DEFAULT_CLIENT_ID;
        private Map<String, String> overrides;

        private Builder(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
        }

        public Builder clientId(String value) {
            this.clientId = value;
            return this;
        }

        public Builder overrides(Map<String, String> value) {
            this.overrides = value;
            return this;
        }

        public KafkaConnectionSettings build() {
            return new KafkaConnectionSettings(this);
        }
    }
}
