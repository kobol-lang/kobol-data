package org.kobol_lang.messaging.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Dead-letter sink for records that cannot be processed. */
interface KafkaDeadLetter {

    void deadLetter(ConsumerRecord<byte[], byte[]> record, int attempts, String reason, Throwable failure);

    void close();
}
