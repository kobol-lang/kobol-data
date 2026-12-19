package org.kobol_lang.messaging.kafka;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic consumer double that re-delivers a record after {@code seek}.
 *
 * <p>The Kafka {@code MockConsumer} removes a record from its queue on poll, so
 * the seek-based retry path cannot be observed with it. This double keeps the
 * last record per partition and puts it back when the adapter seeks.
 */
final class ScriptedConsumer extends MockConsumer<byte[], byte[]> {
    private final Deque<ConsumerRecord<byte[], byte[]>> queued = new ArrayDeque<ConsumerRecord<byte[], byte[]>>();
    private final Map<TopicPartition, ConsumerRecord<byte[], byte[]>> lastDelivered =
        new HashMap<TopicPartition, ConsumerRecord<byte[], byte[]>>();
    private final Map<TopicPartition, Long> committed = new HashMap<TopicPartition, Long>();
    private final AtomicBoolean wakeupRequested = new AtomicBoolean();
    private final AtomicInteger seeks = new AtomicInteger();
    private final AtomicInteger commits = new AtomicInteger();
    private final CountDownLatch subscribed = new CountDownLatch(1);

    private volatile boolean closed;
    private volatile RuntimeException pollFailure;
    private volatile RuntimeException nextCommitFailure;

    ScriptedConsumer() {
        super("earliest");
    }

    void deliver(ConsumerRecord<byte[], byte[]> record) {
        synchronized (this) {
            queued.addLast(record);
        }
    }

    void failPoll(RuntimeException failure) {
        this.pollFailure = failure;
    }

    void failNextCommit(RuntimeException failure) {
        this.nextCommitFailure = failure;
    }

    boolean awaitSubscribed(Duration timeout) {
        try {
            return subscribed.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    long committedOffset(TopicPartition partition) {
        synchronized (this) {
            Long offset = committed.get(partition);
            return offset == null ? -1L : offset;
        }
    }

    int commitCount() {
        return commits.get();
    }

    int seekCount() {
        return seeks.get();
    }

    boolean isClosed() {
        return closed;
    }

    @Override
    public synchronized void subscribe(Collection<String> topics, ConsumerRebalanceListener listener) {
        super.subscribe(topics, listener);
        subscribed.countDown();
    }

    @Override
    public ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
        if (wakeupRequested.getAndSet(false)) {
            throw new WakeupException();
        }
        RuntimeException failure = pollFailure;
        if (failure != null) {
            throw failure;
        }

        ConsumerRecord<byte[], byte[]> record;
        synchronized (this) {
            record = queued.pollFirst();
            if (record != null) {
                lastDelivered.put(partition(record), record);
            }
        }
        if (record == null) {
            pause();
            return ConsumerRecords.<byte[], byte[]>empty();
        }
        return new ConsumerRecords<byte[], byte[]>(
            Collections.singletonMap(partition(record), Collections.singletonList(record)),
            Collections.<TopicPartition, OffsetAndMetadata>emptyMap()
        );
    }

    @Override
    public void seek(TopicPartition partition, long offset) {
        synchronized (this) {
            ConsumerRecord<byte[], byte[]> record = lastDelivered.get(partition);
            if (record != null) {
                queued.addFirst(record);
            }
            seeks.incrementAndGet();
        }
    }

    @Override
    public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
        RuntimeException failure = nextCommitFailure;
        if (failure != null) {
            nextCommitFailure = null;
            throw failure;
        }
        synchronized (this) {
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
                committed.put(entry.getKey(), entry.getValue().offset());
            }
            commits.incrementAndGet();
        }
    }

    @Override
    public synchronized Map<TopicPartition, OffsetAndMetadata> committed(Set<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> result = new HashMap<TopicPartition, OffsetAndMetadata>();
        for (TopicPartition partition : partitions) {
            Long offset = committed.get(partition);
            if (offset != null) {
                result.put(partition, new OffsetAndMetadata(offset));
            }
        }
        return result;
    }

    @Override
    public void wakeup() {
        wakeupRequested.set(true);
    }

    @Override
    public void close(CloseOptions option) {
        closed = true;
    }

    private static TopicPartition partition(ConsumerRecord<byte[], byte[]> record) {
        return new TopicPartition(record.topic(), record.partition());
    }

    private static void pause() {
        try {
            Thread.sleep(2L);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
