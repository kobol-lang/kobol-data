package org.kobol_lang.messaging.rabbitmq;

import com.rabbitmq.client.ConnectionFactory;
import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.messaging.MessagingException;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Connection settings for a RabbitMQ broker. */
public final class RabbitMqConnectionSettings {
    private static final String DEFAULT_HOST = "localhost";
    private static final int DEFAULT_PORT = 5672;
    private static final String DEFAULT_VIRTUAL_HOST = "/";
    private static final String DEFAULT_USERNAME = "guest";
    private static final String DEFAULT_PASSWORD = "guest";
    private static final String DEFAULT_CONNECTION_NAME = "kobol-messaging";
    private static final Duration DEFAULT_HEARTBEAT = Duration.ofSeconds(30L);
    private static final Duration DEFAULT_CONNECTION_TIMEOUT = Duration.ofSeconds(10L);

    private final String host;
    private final int port;
    private final String virtualHost;
    private final String username;
    private final String password;
    private final String connectionName;
    private final Duration requestedHeartbeat;
    private final Duration connectionTimeout;

    private RabbitMqConnectionSettings(Builder builder) {
        this.host = text(builder.host, "Host");
        this.port = port(builder.port);
        this.virtualHost = text(builder.virtualHost, "Virtual host");
        this.username = text(builder.username, "Username");
        this.password = Objects.requireNonNull(builder.password, "Password is required");
        this.connectionName = text(builder.connectionName, "Connection name");
        this.requestedHeartbeat = positive(builder.requestedHeartbeat, "Heartbeat");
        this.connectionTimeout = positive(builder.connectionTimeout, "Connection timeout");
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Parses an AMQP URI such as {@code amqp://user:pass@host:5672/%2f}. */
    public static RabbitMqConnectionSettings fromUri(String uri) {
        String value = text(uri, "AMQP URI");
        try {
            ConnectionFactory factory = new ConnectionFactory();
            factory.setUri(value);
            return builder()
                .host(factory.getHost())
                .port(factory.getPort())
                .virtualHost(factory.getVirtualHost())
                .username(factory.getUsername())
                .password(factory.getPassword())
                .build();
        } catch (Exception failure) {
            throw new MessagingException(
                "Invalid AMQP URI",
                "configure",
                "rabbitmq",
                ErrorCategory.CONFIGURATION,
                "Use an AMQP URI with a host, optional credentials, and a virtual host.",
                failure
            );
        }
    }

    ConnectionFactory factory() {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setVirtualHost(virtualHost);
        factory.setUsername(username);
        factory.setPassword(password);
        factory.setRequestedHeartbeat((int) requestedHeartbeat.getSeconds());
        factory.setConnectionTimeout((int) connectionTimeout.toMillis());
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(false);

        Map<String, Object> clientProperties = new HashMap<String, Object>();
        clientProperties.put("connection_name", connectionName);
        factory.setClientProperties(clientProperties);
        return factory;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public String getVirtualHost() {
        return virtualHost;
    }

    public String getUsername() {
        return username;
    }

    public String getConnectionName() {
        return connectionName;
    }

    public Duration getRequestedHeartbeat() {
        return requestedHeartbeat;
    }

    public Duration getConnectionTimeout() {
        return connectionTimeout;
    }

    @Override
    public String toString() {
        return "RabbitMqConnectionSettings{"
            + "host='" + host + '\''
            + ", port=" + port
            + ", virtualHost='" + virtualHost + '\''
            + ", username='" + username + '\''
            + ", connectionName='" + connectionName + '\''
            + '}';
    }

    private static String text(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    private static int port(int value) {
        if (value < 1 || value > 65535) {
            throw new IllegalArgumentException("Port must be between 1 and 65535");
        }
        return value;
    }

    private static Duration positive(Duration value, String name) {
        Objects.requireNonNull(value, name + " is required");
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    /** Fluent builder for {@link RabbitMqConnectionSettings}. */
    public static final class Builder {
        private String host = DEFAULT_HOST;
        private int port = DEFAULT_PORT;
        private String virtualHost = DEFAULT_VIRTUAL_HOST;
        private String username = DEFAULT_USERNAME;
        private String password = DEFAULT_PASSWORD;
        private String connectionName = DEFAULT_CONNECTION_NAME;
        private Duration requestedHeartbeat = DEFAULT_HEARTBEAT;
        private Duration connectionTimeout = DEFAULT_CONNECTION_TIMEOUT;

        private Builder() {
        }

        public Builder host(String value) {
            this.host = value;
            return this;
        }

        public Builder port(int value) {
            this.port = value;
            return this;
        }

        public Builder virtualHost(String value) {
            this.virtualHost = value;
            return this;
        }

        public Builder username(String value) {
            this.username = value;
            return this;
        }

        public Builder password(String value) {
            this.password = value;
            return this;
        }

        public Builder connectionName(String value) {
            this.connectionName = value;
            return this;
        }

        public Builder requestedHeartbeat(Duration value) {
            this.requestedHeartbeat = value;
            return this;
        }

        public Builder connectionTimeout(Duration value) {
            this.connectionTimeout = value;
            return this;
        }

        public RabbitMqConnectionSettings build() {
            return new RabbitMqConnectionSettings(this);
        }
    }
}
