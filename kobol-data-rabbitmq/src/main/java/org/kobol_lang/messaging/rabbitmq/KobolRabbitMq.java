package org.kobol_lang.messaging.rabbitmq;

/** Plain-language entry points for RabbitMQ adapter construction. */
public final class KobolRabbitMq {
    private KobolRabbitMq() {
    }

    public static RabbitMqSettings settings(
        String amqpUri,
        String queue,
        String exchange,
        String routingKey,
        long prefetch,
        long concurrency
    ) {
        RabbitMqConnectionSettings connection = RabbitMqConnectionSettings.fromUri(amqpUri);
        RabbitMqTopology topology = RabbitMqTopology.builder(queue, exchange, routingKey).build();
        return RabbitMqSettings.builder(connection, topology)
            .prefetch(Math.toIntExact(prefetch))
            .concurrency(Math.toIntExact(concurrency))
            .build();
    }

    public static RabbitMqPublisher publisher(RabbitMqSettings settings) {
        return new RabbitMqPublisher(settings);
    }

    public static RabbitMqConsumer consumer(RabbitMqSettings settings) {
        return new RabbitMqConsumer(settings);
    }

    public static RabbitMqOutboxDispatcher outboxDispatcher(RabbitMqPublisher publisher) {
        return new RabbitMqOutboxDispatcher(publisher);
    }
}
