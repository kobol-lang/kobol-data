package org.kobol_lang.messaging.kafka;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.messaging.Acknowledgement;
import org.kobol_lang.messaging.MessageEnvelope;
import org.kobol_lang.messaging.MessageHandler;
import org.kobol_lang.messaging.MessagingException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaConsumerTest {

    @Test
    void startsThroughVendorNeutralHandlerPort() throws Exception {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters =
            new KafkaTestSupport.RecordingDeadLetter();
        KafkaConsumer consumer = new KafkaConsumer(
            settings(),
            null,
            () -> fake,
            () -> deadLetters
        );
        try {
            consumer.start(message -> Acknowledgement.ACK);
            assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
            assertTrue(consumer.isStarted());
        } finally {
            consumer.close();
        }
    }

    @Test
    void offsetCommitsOnlyAfterHandlerAcknowledges() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        AtomicInteger handled = new AtomicInteger();
        AtomicInteger committedDuringHandler = new AtomicInteger(-1);
        MessageHandler handler = message -> {
            handled.incrementAndGet();
            committedDuringHandler.set((int) fake.committedOffset(KafkaTestSupport.PARTITION));
            return Acknowledgement.ACK;
        };
        KafkaConsumer consumer = consumer(fake, deadLetters, handler, KafkaTestSupport.consumerSettings());

        try {
            consumer.start();
            assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
            fake.deliver(KafkaTestSupport.record("m-1", 0L));

            KafkaTestSupport.await(
                () -> handled.get() == 1 && fake.committedOffset(KafkaTestSupport.PARTITION) == 1L,
                "Offset must commit after the handler acknowledges"
            );
            assertEquals(-1L, committedDuringHandler.get());
            assertEquals(0, deadLetters.count());
            assertEquals(1, fake.commitCount());
        } finally {
            consumer.close();
        }
    }

    @Test
    void retrySeeksThenAcknowledgesTheSameRecord() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        AtomicInteger handled = new AtomicInteger();
        MessageHandler handler = message -> {
            handled.incrementAndGet();
            return handled.get() == 1 ? Acknowledgement.RETRY : Acknowledgement.ACK;
        };
        KafkaConsumer consumer = consumer(fake, deadLetters, handler, KafkaTestSupport.consumerSettings());

        try {
            consumer.start();
            assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
            fake.deliver(KafkaTestSupport.record("m-1", 0L));

            KafkaTestSupport.await(
                () -> handled.get() == 2 && fake.committedOffset(KafkaTestSupport.PARTITION) == 1L,
                "Retry must re-deliver the record and commit after the later ACK"
            );
            assertTrue(fake.seekCount() >= 1);
            assertEquals(0, deadLetters.count());
        } finally {
            consumer.close();
        }
    }

    @Test
    void maxAttemptsMovesRecordToDeadLetterThenCommits() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        AtomicInteger handled = new AtomicInteger();
        MessageHandler handler = message -> {
            handled.incrementAndGet();
            return Acknowledgement.RETRY;
        };
        KafkaConsumer consumer = consumer(fake, deadLetters, handler, builder().maxAttempts(2).build());

        try {
            consumer.start();
            assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
            fake.deliver(KafkaTestSupport.record("m-1", 0L));

            KafkaTestSupport.await(
                () -> deadLetters.count() == 1 && fake.committedOffset(KafkaTestSupport.PARTITION) == 1L,
                "Exhausted retries must publish to the dead-letter queue and commit the offset"
            );
            assertEquals(2, handled.get());
            assertEquals("max-attempts", deadLetters.records().get(0).reason());
            assertEquals(2, deadLetters.records().get(0).attempts());
        } finally {
            consumer.close();
        }
    }

    @Test
    void rejectionMovesRecordToDeadLetterThenCommits() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        MessageHandler handler = message -> Acknowledgement.REJECT;
        KafkaConsumer consumer = consumer(fake, deadLetters, handler, KafkaTestSupport.consumerSettings());

        try {
            consumer.start();
            assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
            fake.deliver(KafkaTestSupport.record("m-1", 4L));

            KafkaTestSupport.await(
                () -> deadLetters.count() == 1 && fake.committedOffset(KafkaTestSupport.PARTITION) == 5L,
                "Reject must publish to the dead-letter queue and commit after the publish"
            );
            assertEquals("rejected", deadLetters.records().get(0).reason());
        } finally {
            consumer.close();
        }
    }

    @Test
    void malformedRecordWithoutMessageIdIsDeadLettered() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        MessageHandler handler = message -> {
            throw new AssertionError("Malformed record must not reach the handler");
        };
        KafkaConsumer consumer = consumer(fake, deadLetters, handler, KafkaTestSupport.consumerSettings());

        try {
            consumer.start();
            assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
            fake.deliver(KafkaTestSupport.recordWithoutId(7L));

            KafkaTestSupport.await(
                () -> deadLetters.count() == 1 && fake.committedOffset(KafkaTestSupport.PARTITION) == 8L,
                "Malformed record must be dead-lettered and committed"
            );
            assertEquals("missing-message-id", deadLetters.records().get(0).reason());
        } finally {
            consumer.close();
        }
    }

    @Test
    void terminalHandlerFailureIsDeadLetteredAsReject() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        MessageHandler handler = message -> {
            throw new MessagingException(
                "terminal",
                "consume",
                "kafka",
                ErrorCategory.TERMINAL,
                "fix",
                null
            );
        };
        KafkaConsumer consumer = consumer(fake, deadLetters, handler, KafkaTestSupport.consumerSettings());

        try {
            consumer.start();
            assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
            fake.deliver(KafkaTestSupport.record("m-1", 0L));

            KafkaTestSupport.await(
                () -> deadLetters.count() == 1 && fake.committedOffset(KafkaTestSupport.PARTITION) == 1L,
                "Terminal handler failure must reject the message"
            );
            assertEquals("rejected", deadLetters.records().get(0).reason());
        } finally {
            consumer.close();
        }
    }

    @Test
    void commitFailureSeeksAndRetriesBeforeCommitting() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        AtomicInteger handled = new AtomicInteger();
        MessageHandler handler = message -> {
            handled.incrementAndGet();
            return Acknowledgement.ACK;
        };
        fake.failNextCommit(new TimeoutException("commit slow"));
        KafkaConsumer consumer = consumer(fake, deadLetters, handler, KafkaTestSupport.consumerSettings());

        try {
            consumer.start();
            assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
            fake.deliver(KafkaTestSupport.record("m-1", 0L));

            KafkaTestSupport.await(
                () -> handled.get() == 2 && fake.committedOffset(KafkaTestSupport.PARTITION) == 1L,
                "Commit failure must re-deliver the record and commit on the second pass"
            );
            assertNotNull(consumer.getLastFailure());
            assertEquals(ErrorCategory.RETRYABLE, consumer.getLastFailure().getCategory());
        } finally {
            consumer.close();
        }
    }

    @Test
    void configurationFailureStopsThePollingThread() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        fake.failPoll(new AuthenticationException("bad credentials"));
        KafkaConsumer consumer = consumer(fake, deadLetters, message -> Acknowledgement.ACK, settings());

        try {
            consumer.start();
            KafkaTestSupport.await(
                () -> consumer.getLastFailure() != null && !consumer.isRunning(),
                "Configuration failure must stop polling"
            );
            assertEquals(ErrorCategory.CONFIGURATION, consumer.getLastFailure().getCategory());
        } finally {
            consumer.close();
        }
    }

    @Test
    void repeatedRetryableFailuresStopAfterTheConfiguredBound() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaTestSupport.RecordingDeadLetter deadLetters = new KafkaTestSupport.RecordingDeadLetter();
        fake.failPoll(new org.apache.kafka.common.KafkaException("broker down"));
        KafkaConsumer consumer = consumer(
            fake,
            deadLetters,
            message -> Acknowledgement.ACK,
            builder().maxConsecutiveFailures(3).build()
        );

        try {
            consumer.start();
            KafkaTestSupport.await(
                () -> consumer.getLastFailure() != null && !consumer.isRunning(),
                "Bounded consecutive failures must stop polling"
            );
            assertEquals(ErrorCategory.RETRYABLE, consumer.getLastFailure().getCategory());
        } finally {
            consumer.close();
        }
    }

    @Test
    void startAfterCloseIsRejectedAndCloseIsIdempotent() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaConsumer consumer = consumer(
            fake,
            new KafkaTestSupport.RecordingDeadLetter(),
            message -> Acknowledgement.ACK,
            settings()
        );

        consumer.close();
        consumer.close();

        MessagingException failure = assertThrows(MessagingException.class, consumer::start);
        assertEquals(ErrorCategory.TERMINAL, failure.getCategory());
        assertFalse(consumer.isRunning());
    }

    @Test
    void closeDrainsThePollingThreadAndClosesTheClient() {
        ScriptedConsumer fake = new ScriptedConsumer();
        KafkaConsumer consumer = consumer(
            fake,
            new KafkaTestSupport.RecordingDeadLetter(),
            message -> Acknowledgement.ACK,
            settings()
        );

        consumer.start();
        assertTrue(fake.awaitSubscribed(Duration.ofSeconds(2L)));
        consumer.close();

        assertTrue(consumer.awaitTermination(Duration.ofSeconds(2L)));
        assertFalse(consumer.isRunning());
        assertTrue(fake.isClosed());
    }

    private static KafkaConsumerSettings settings() {
        return builder().build();
    }

    private static KafkaConsumerSettings.Builder builder() {
        return KafkaConsumerSettings.builder(
                KafkaTestSupport.connection(),
                KafkaTestSupport.topic(),
                KafkaTestSupport.GROUP
            )
            .pollTimeout(Duration.ofMillis(20L))
            .retryBackoff(Duration.ofMillis(5L))
            .commitTimeout(Duration.ofSeconds(2L))
            .shutdownTimeout(Duration.ofSeconds(2L))
            .maxAttempts(5)
            .maxConsecutiveFailures(3)
            .maxPollRecords(10);
    }

    private static KafkaConsumer consumer(
        ScriptedConsumer fake,
        KafkaTestSupport.RecordingDeadLetter deadLetters,
        MessageHandler handler,
        KafkaConsumerSettings settings
    ) {
        return new KafkaConsumer(settings, handler, () -> fake, () -> deadLetters);
    }
}
