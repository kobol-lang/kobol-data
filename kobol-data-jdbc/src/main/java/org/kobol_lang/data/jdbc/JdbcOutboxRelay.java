package org.kobol_lang.data.jdbc;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.Failure;
import org.kobol_lang.data.KobolDataException;
import org.kobol_lang.data.OutboxDispatcher;
import org.kobol_lang.data.OutboxLease;
import org.kobol_lang.data.OutboxStore;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionRuntime;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Lease-based outbox relay.
 *
 * <p>The relay leases a bounded batch in one short transaction, delivers each
 * message outside a database transaction, and records the outcome in a second
 * transaction. A scheduled heartbeat extends the lease while a slow delivery is
 * still in flight. A crashed relay leaves an expired lease that another relay
 * can claim.
 *
 * <p>Delivery is at least once. Consumers use {@link JdbcInboxStore} to make the
 * business effect idempotent.
 */
public final class JdbcOutboxRelay implements AutoCloseable {
    private final TransactionRuntime transactions;
    private final OutboxStore outbox;
    private final OutboxDispatcher dispatcher;
    private final OutboxRelaySettings settings;
    private final ScheduledExecutorService heartbeats;
    private final AtomicBoolean running = new AtomicBoolean();
    private final Object dispatchLock = new Object();

    private volatile Thread worker;

    public JdbcOutboxRelay(
        TransactionRuntime transactions,
        OutboxStore outbox,
        OutboxDispatcher dispatcher,
        OutboxRelaySettings settings
    ) {
        this.transactions = Objects.requireNonNull(transactions, "Transaction runtime is required");
        this.outbox = Objects.requireNonNull(outbox, "Outbox store is required");
        this.dispatcher = Objects.requireNonNull(dispatcher, "Outbox dispatcher is required");
        this.settings = Objects.requireNonNull(settings, "Relay settings are required");
        this.heartbeats = Executors.newSingleThreadScheduledExecutor(new HeartbeatThreadFactory());
    }

    /** Leases and delivers one batch. Returns the number of messages processed. */
    public int relayOnce() {
        synchronized (dispatchLock) {
            List<OutboxLease> leases = transactions.execute(
                TransactionOptions.defaults(),
                unitOfWork -> outbox.lease(
                    unitOfWork,
                    settings.getBatchSize(),
                    settings.getLeaseDuration()
                )
            );
            for (OutboxLease lease : leases) {
                dispatch(lease);
            }
            return leases.size();
        }
    }

    /** Starts one background relay thread. Calling it twice has no effect. */
    public void start() {
        if (heartbeats.isShutdown() || !running.compareAndSet(false, true)) {
            return;
        }
        Thread thread = new Thread(this::runLoop, "kobol-outbox-relay");
        thread.setDaemon(true);
        worker = thread;
        thread.start();
    }

    @Override
    public void close() {
        running.set(false);
        Thread thread = worker;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(settings.getShutdownTimeout().toMillis());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        heartbeats.shutdownNow();
        try {
            heartbeats.awaitTermination(settings.getShutdownTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void dispatch(OutboxLease lease) {
        LeaseHeartbeat heartbeat = startHeartbeat(lease);
        Exception deliveryFailure = null;
        try {
            dispatcher.dispatch(lease.getMessage());
        } catch (Exception failure) {
            deliveryFailure = failure;
        } finally {
            heartbeat.stop();
        }

        if (deliveryFailure == null) {
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                outbox.complete(unitOfWork, lease);
                return null;
            });
        } else if (deliveryFailure instanceof InterruptedException) {
            // A shutdown interrupt must not burn an attempt. The lease expires
            // and another relay retries the message.
            Thread.currentThread().interrupt();
        } else {
            Failure failure = failure(deliveryFailure);
            transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
                outbox.fail(unitOfWork, lease, failure);
                return null;
            });
        }
    }

    private LeaseHeartbeat startHeartbeat(OutboxLease lease) {
        if (heartbeats.isShutdown()) {
            return LeaseHeartbeat.none();
        }
        long interval = settings.getHeartbeatInterval().toMillis();
        ScheduledFuture<?> future = heartbeats.scheduleAtFixedRate(
            () -> renew(lease),
            interval,
            interval,
            TimeUnit.MILLISECONDS
        );
        return new LeaseHeartbeat(future);
    }

    private void renew(OutboxLease lease) {
        try {
            transactions.execute(TransactionOptions.defaults(), unitOfWork ->
                outbox.heartbeat(unitOfWork, lease, settings.getLeaseDuration())
            );
        } catch (RuntimeException ignored) {
            // A lost lease is caught by complete or fail. The relay retries later.
        }
    }

    private void runLoop() {
        while (running.get()) {
            try {
                int processed = relayOnce();
                if (processed == 0) {
                    sleep(settings.getPollInterval().toMillis());
                }
            } catch (RuntimeException failure) {
                sleep(settings.getPollInterval().toMillis());
            }
        }
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static Failure failure(Exception failure) {
        ErrorCategory category = failure instanceof KobolDataException
            ? ((KobolDataException) failure).getCategory()
            : ErrorCategory.RETRYABLE;
        String message = failure instanceof KobolDataException
            ? failure.getMessage()
            : failure.getClass().getSimpleName();
        return new Failure(category, message, Instant.now());
    }

    private static final class LeaseHeartbeat {
        private final ScheduledFuture<?> future;

        private LeaseHeartbeat(ScheduledFuture<?> future) {
            this.future = future;
        }

        private static LeaseHeartbeat none() {
            return new LeaseHeartbeat(null);
        }

        private void stop() {
            if (future != null) {
                future.cancel(false);
            }
        }
    }

    private static final class HeartbeatThreadFactory implements ThreadFactory {
        @Override
        public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "kobol-outbox-heartbeat");
            thread.setDaemon(true);
            return thread;
        }
    }
}
