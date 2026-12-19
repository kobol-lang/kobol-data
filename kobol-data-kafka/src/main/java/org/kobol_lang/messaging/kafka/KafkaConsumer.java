package org.kobol_lang.messaging.kafka;

import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessageHandler;
import org.kobol_lang.messaging.MessageConsumer;
import org.kobol_lang.messaging.MessagingException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Kafka consumer with manual offset commits, one processing thread, retry, and
 * a poison-message dead-letter path.
 *
 * <p>Offsets commit only after the handler returns {@code ACK}, so an {@code
 * InboxMessageHandler} keeps the business commit and the offset commit in the
 * correct order. A rebalance callback runs on the same thread as processing, so
 * no handler is running while partitions move. The cooperative sticky assignor
 * prevents two members from owning one partition during a rebalance.
 *
 * <p>Ordering is per partition. Messages keep order only when they share a
 * routing key, which becomes the Kafka record key.
 */
public final class KafkaConsumer implements MessageConsumer {
    private final KafkaConsumerSettings settings;
    private volatile MessageHandler handler;
    private final Supplier<Consumer<byte[], byte[]>> consumerFactory;
    private final Supplier<KafkaDeadLetter> deadLetterFactory;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closing = new AtomicBoolean();
    private final Object lifecycleLock = new Object();
    private final InFlight inFlight = new InFlight();
    private final Map<String, Integer> retryAttempts = new HashMap<String, Integer>();
    private final Set<String> deadLettered = new HashSet<String>();
    private final Map<String, Integer> failureStreak = new HashMap<String, Integer>();

    private volatile Consumer<byte[], byte[]> consumer;
    private volatile Thread worker;
    private volatile boolean running;
    private volatile boolean failedPermanently;
    private volatile MessagingException lastFailure;

    public KafkaConsumer(KafkaConsumerSettings settings) {
        this(settings, null, null, null);
    }

    public KafkaConsumer(KafkaConsumerSettings settings, MessageHandler handler) {
        this(settings, handler, null, null);
    }

    KafkaConsumer(
        KafkaConsumerSettings settings,
        MessageHandler handler,
        Supplier<Consumer<byte[], byte[]>> consumerFactory,
        Supplier<KafkaDeadLetter> deadLetterFactory
    ) {
        this.settings = Objects.requireNonNull(settings, "Kafka consumer settings are required");
        this.handler = handler;
        this.consumerFactory = consumerFactory == null ? this::createConsumer : consumerFactory;
        this.deadLetterFactory = deadLetterFactory == null ? this::createDeadLetter : deadLetterFactory;
    }

    /** Starts the polling thread. Calling it twice has no effect. */
    public void start() {
        synchronized (lifecycleLock) {
            if (handler == null) {
                throw KafkaErrors.configuration("Message handler is required", null);
            }
            if (closing.get()) {
                throw KafkaErrors.closed("start");
            }
            if (!started.compareAndSet(false, true)) {
                return;
            }
            Thread thread = new Thread(this::run, "kobol-kafka-consumer-" + settings.getGroupId());
            thread.setDaemon(true);
            worker = thread;
            thread.start();
        }
    }

    @Override
    public void start(MessageHandler handler) {
        MessageHandler supplied = Objects.requireNonNull(handler, "Message handler is required");
        synchronized (lifecycleLock) {
            if (this.handler != null && this.handler != supplied) {
                throw KafkaErrors.configuration(
                    "Consumer already has a different handler",
                    null
                );
            }
            this.handler = supplied;
            start();
        }
    }

    @Override
    public boolean isStarted() {
        return started.get();
    }

    public boolean isRunning() {
        return running;
    }

    public int getInFlight() {
        return inFlight.count();
    }

    /** Last typed failure, or {@code null} when the consumer has not failed. */
    public MessagingException getLastFailure() {
        return lastFailure;
    }

    /** Waits for the polling thread to stop, up to the supplied deadline. */
    public boolean awaitTermination(Duration timeout) {
        Objects.requireNonNull(timeout, "Timeout is required");
        Thread thread = worker;
        if (thread == null) {
            return true;
        }
        try {
            thread.join(timeout.toMillis());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return !thread.isAlive();
        }
        return !thread.isAlive();
    }

    @Override
    public void close() {
        synchronized (lifecycleLock) {
            if (!closing.compareAndSet(false, true)) {
                return;
            }
            inFlight.stopAccepting();
            Consumer<byte[], byte[]> current = consumer;
            if (current != null) {
                try {
                    current.wakeup();
                } catch (RuntimeException ignored) {
                    // The thread may already be closing the consumer.
                }
            }
        }

        Thread thread = worker;
        if (thread == null) {
            return;
        }
        try {
            thread.join(settings.getShutdownTimeout().toMillis());
            if (thread.isAlive()) {
                thread.interrupt();
                thread.join(TimeUnit.SECONDS.toMillis(1L));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        Consumer<byte[], byte[]> delegate = null;
        KafkaDeadLetter deadLetters = null;
        running = true;
        try {
            delegate = consumerFactory.get();
            consumer = delegate;
            deadLetters = deadLetterFactory.get();
            delegate.subscribe(
                Collections.singleton(settings.getTopic().getName()),
                new RebalanceListener(delegate)
            );

            int consecutiveFailures = 0;
            boolean stop = false;
            while (!closing.get() && !stop && !failedPermanently) {
                ConsumerRecords<byte[], byte[]> records;
                try {
                    records = delegate.poll(settings.getPollTimeout());
                    consecutiveFailures = 0;
                } catch (WakeupException wakeup) {
                    if (closing.get()) {
                        break;
                    }
                    lastFailure = KafkaErrors.consume(wakeup);
                    break;
                } catch (RuntimeException failure) {
                    MessagingException mapped = KafkaErrors.consume(failure);
                    lastFailure = mapped;
                    if (mapped.getCategory() == org.kobol_lang.data.ErrorCategory.CONFIGURATION
                        || mapped.getCategory() == org.kobol_lang.data.ErrorCategory.TERMINAL) {
                        break;
                    }
                    consecutiveFailures++;
                    if (consecutiveFailures >= settings.getMaxConsecutiveFailures()) {
                        break;
                    }
                    backoff();
                    continue;
                }

                for (ConsumerRecord<byte[], byte[]> record : records) {
                    if (closing.get() || !inFlight.begin()) {
                        break;
                    }
                    try {
                        Outcome outcome = process(delegate, deadLetters, record);
                        if (outcome == Outcome.STOP) {
                            stop = true;
                            break;
                        }
                        if (outcome == Outcome.BREAK_BATCH) {
                            break;
                        }
                    } finally {
                        inFlight.end();
                    }
                }
            }
        } catch (RuntimeException failure) {
            lastFailure = failure instanceof MessagingException
                ? (MessagingException) failure
                : KafkaErrors.consume(failure);
        } finally {
            running = false;
            consumer = null;
            if (delegate != null) {
                closeQuietly(delegate);
            }
            if (deadLetters != null) {
                try {
                    deadLetters.close();
                } catch (RuntimeException ignored) {
                    // Close is best effort.
                }
            }
        }
    }

    private Outcome process(
        Consumer<byte[], byte[]> delegate,
        KafkaDeadLetter deadLetters,
        ConsumerRecord<byte[], byte[]> record
    ) {
        String key = recordKey(record);
        if (deadLettered.contains(key)) {
            boolean committed = commit(delegate, record);
            if (committed) {
                deadLettered.remove(key);
                failureStreak.remove(key);
            }
            return committed ? Outcome.CONTINUE : Outcome.BREAK_BATCH;
        }

        String messageId = KafkaHeaders.messageId(record);
        if (messageId == null) {
            return deadLetterAndCommit(delegate, deadLetters, record, 1, "missing-message-id", null);
        }

        MessageEnvelope message;
        try {
            message = KafkaHeaders.from(record);
        } catch (RuntimeException malformed) {
            return deadLetterAndCommit(delegate, deadLetters, record, 1, "malformed-message", malformed);
        }

        Acknowledgement acknowledgement;
        try {
            acknowledgement = handler.handle(message);
        } catch (RuntimeException failure) {
            acknowledgement = KafkaErrors.acknowledgement(failure);
        }

        switch (acknowledgement) {
            case ACK:
                retryAttempts.remove(key);
                return commit(delegate, record) ? Outcome.CONTINUE : Outcome.BREAK_BATCH;
            case REJECT:
                return deadLetterAndCommit(
                    delegate,
                    deadLetters,
                    record,
                    attemptCount(key),
                    "rejected",
                    null
                );
            case RETRY:
            default:
                int attempts = attemptCount(key) + 1;
                if (attempts >= settings.getMaxAttempts()) {
                    retryAttempts.remove(key);
                    return deadLetterAndCommit(
                        delegate,
                        deadLetters,
                        record,
                        attempts,
                        "max-attempts",
                        null
                    );
                }
                retryAttempts.put(key, attempts);
                if (!seek(delegate, record)) {
                    return Outcome.STOP;
                }
                backoff();
                return Outcome.BREAK_BATCH;
        }
    }

    private Outcome deadLetterAndCommit(
        Consumer<byte[], byte[]> delegate,
        KafkaDeadLetter deadLetters,
        ConsumerRecord<byte[], byte[]> record,
        int attempts,
        String reason,
        Throwable failure
    ) {
        String key = recordKey(record);
        try {
            deadLetters.deadLetter(record, attempts, reason, failure);
            deadLettered.add(key);
        } catch (RuntimeException deadLetterFailure) {
            lastFailure = deadLetterFailure instanceof MessagingException
                ? (MessagingException) deadLetterFailure
                : KafkaErrors.deadLetter(deadLetterFailure);
            recordFailure(key);
            if (failedPermanently || !seek(delegate, record)) {
                return Outcome.STOP;
            }
            backoff();
            return Outcome.BREAK_BATCH;
        }
        boolean committed = commit(delegate, record);
        if (committed) {
            deadLettered.remove(key);
            retryAttempts.remove(key);
            failureStreak.remove(key);
        }
        return committed ? Outcome.CONTINUE : Outcome.BREAK_BATCH;
    }

    private boolean commit(Consumer<byte[], byte[]> delegate, ConsumerRecord<byte[], byte[]> record) {
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        Map<TopicPartition, OffsetAndMetadata> offsets = Collections.singletonMap(
            partition,
            new OffsetAndMetadata(record.offset() + 1L)
        );
        try {
            delegate.commitSync(offsets, settings.getCommitTimeout());
            failureStreak.remove(recordKey(record));
            return true;
        } catch (RuntimeException failure) {
            lastFailure = KafkaErrors.commit(failure);
            recordFailure(recordKey(record));
            if (failedPermanently || !seek(delegate, record)) {
                return false;
            }
            backoff();
            return false;
        }
    }

    private boolean seek(Consumer<byte[], byte[]> delegate, ConsumerRecord<byte[], byte[]> record) {
        try {
            delegate.seek(
                new TopicPartition(record.topic(), record.partition()),
                record.offset()
            );
            return true;
        } catch (RuntimeException failure) {
            lastFailure = KafkaErrors.consume(failure);
            return false;
        }
    }

    private int attemptCount(String key) {
        Integer attempts = retryAttempts.get(key);
        return attempts == null ? 0 : attempts;
    }

    private void recordFailure(String key) {
        Integer current = failureStreak.get(key);
        int next = current == null ? 1 : current + 1;
        if (next >= settings.getMaxConsecutiveFailures()) {
            failureStreak.remove(key);
            failedPermanently = true;
        } else {
            failureStreak.put(key, next);
        }
    }

    private void backoff() {
        long deadline = System.nanoTime() + settings.getRetryBackoff().toNanos();
        while (!closing.get()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                return;
            }
            try {
                Thread.sleep(Math.max(1L, Math.min(50L, TimeUnit.NANOSECONDS.toMillis(remaining))));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private Consumer<byte[], byte[]> createConsumer() {
        try {
            return new org.apache.kafka.clients.consumer.KafkaConsumer<byte[], byte[]>(
                settings.toConsumerProperties()
            );
        } catch (RuntimeException failure) {
            throw KafkaErrors.configuration("Kafka consumer creation failed", failure);
        }
    }

    private KafkaDeadLetter createDeadLetter() {
        return new KafkaDeadLetterPublisher(
            settings.getConnection(),
            settings.getTopic(),
            settings.getCommitTimeout(),
            settings.getShutdownTimeout()
        );
    }

    private void closeQuietly(Consumer<byte[], byte[]> delegate) {
        try {
            delegate.close(CloseOptions.timeout(settings.getShutdownTimeout()));
        } catch (RuntimeException ignored) {
            // Close is best effort.
        }
    }

    private static String recordKey(ConsumerRecord<byte[], byte[]> record) {
        return record.topic() + ":" + record.partition() + ":" + record.offset();
    }

    private final class RebalanceListener implements ConsumerRebalanceListener {
        private final Consumer<byte[], byte[]> delegate;

        private RebalanceListener(Consumer<byte[], byte[]> delegate) {
            this.delegate = delegate;
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            try {
                delegate.commitSync(settings.getCommitTimeout());
            } catch (RuntimeException failure) {
                lastFailure = KafkaErrors.commit(failure);
            }
            Iterator<String> keys = retryAttempts.keySet().iterator();
            while (keys.hasNext()) {
                String key = keys.next();
                for (TopicPartition partition : partitions) {
                    if (key.startsWith(partition.topic() + ":" + partition.partition() + ":")) {
                        keys.remove();
                        break;
                    }
                }
            }
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            // The consumer resumes from the committed offset for each partition.
        }
    }

    /** Result of one record decision. */
    private enum Outcome {
        CONTINUE,
        BREAK_BATCH,
        STOP
    }

    /** Bounded in-flight counter used by the shutdown drain. */
    private static final class InFlight {
        private final Object monitor = new Object();
        private int count;
        private boolean accepting = true;

        private boolean begin() {
            synchronized (monitor) {
                if (!accepting) {
                    return false;
                }
                count++;
                return true;
            }
        }

        private void end() {
            synchronized (monitor) {
                count--;
                if (count == 0) {
                    monitor.notifyAll();
                }
            }
        }

        private void stopAccepting() {
            synchronized (monitor) {
                accepting = false;
            }
        }

        private int count() {
            synchronized (monitor) {
                return count;
            }
        }
    }
}
