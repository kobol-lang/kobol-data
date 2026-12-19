package org.kobol_lang.messaging.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/** Declares the durable exchange, queue, retry queue, and dead-letter topology. */
final class RabbitMqTopologyDeclarer {
    private RabbitMqTopologyDeclarer() {
    }

    static void declare(Channel channel, RabbitMqTopology topology) throws IOException {
        channel.exchangeDeclare(topology.getExchange(), BuiltinExchangeType.DIRECT, true);
        channel.exchangeDeclare(topology.getDeadLetterExchange(), BuiltinExchangeType.DIRECT, true);

        Map<String, Object> retryArguments = new HashMap<String, Object>();
        retryArguments.put("x-message-ttl", topology.getRetryDelay().toMillis());
        retryArguments.put("x-dead-letter-exchange", topology.getExchange());
        retryArguments.put("x-dead-letter-routing-key", topology.getRoutingKey());
        channel.queueDeclare(topology.getRetryQueue(), true, false, false, retryArguments);

        Map<String, Object> queueArguments = new HashMap<String, Object>();
        queueArguments.put("x-dead-letter-exchange", topology.getDeadLetterExchange());
        queueArguments.put("x-dead-letter-routing-key", topology.getDeadLetterRoutingKey());
        channel.queueDeclare(topology.getQueue(), true, false, false, queueArguments);
        channel.queueBind(topology.getQueue(), topology.getExchange(), topology.getRoutingKey());

        channel.queueDeclare(topology.getDeadLetterQueue(), true, false, false, null);
        channel.queueBind(
            topology.getDeadLetterQueue(),
            topology.getDeadLetterExchange(),
            topology.getDeadLetterRoutingKey()
        );
    }
}
