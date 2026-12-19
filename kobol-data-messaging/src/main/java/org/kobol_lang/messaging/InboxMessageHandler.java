package org.kobol_lang.messaging;

import org.kobol_lang.data.ErrorCategory;
import org.kobol_lang.data.InboxStore;
import org.kobol_lang.data.TransactionOptions;
import org.kobol_lang.data.TransactionRuntime;

import java.time.Instant;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Runs message business work inside the inbox transaction.
 *
 * <p>This decorator makes the consumer acknowledgement safe: {@code ACK} is
 * returned only after the inbox row and the business work commit together. A
 * duplicate message id returns {@code ACK} without running the work. {@code
 * RETRY} and {@code REJECT} roll the transaction back so the broker can
 * redeliver or dead-letter the message.
 */
public final class InboxMessageHandler implements MessageHandler {
    private final TransactionRuntime transactions;
    private final InboxStore inbox;
    private final MessageWork work;
    private final TransactionOptions options;
    private final Supplier<Instant> clock;

    public InboxMessageHandler(
        TransactionRuntime transactions,
        InboxStore inbox,
        MessageWork work
    ) {
        this(transactions, inbox, work, TransactionOptions.defaults(), new Supplier<Instant>() {
            @Override
            public Instant get() {
                return Instant.now();
            }
        });
    }

    public InboxMessageHandler(
        TransactionRuntime transactions,
        InboxStore inbox,
        MessageWork work,
        TransactionOptions options,
        Supplier<Instant> clock
    ) {
        this.transactions = Objects.requireNonNull(transactions, "Transaction runtime is required");
        this.inbox = Objects.requireNonNull(inbox, "Inbox store is required");
        this.work = Objects.requireNonNull(work, "Message work is required");
        this.options = Objects.requireNonNull(options, "Transaction options are required");
        this.clock = Objects.requireNonNull(clock, "Clock is required");
    }

    @Override
    public Acknowledgement handle(final MessageEnvelope message) {
        Objects.requireNonNull(message, "Message is required");
        try {
            transactions.execute(options, unitOfWork -> {
                inbox.apply(unitOfWork, message.toInboxMessage(clock.get()), active -> {
                    Acknowledgement result = work.handle(message, active);
                    if (result != Acknowledgement.ACK) {
                        throw new DeferredAcknowledgement(result);
                    }
                });
                return null;
            });
            return Acknowledgement.ACK;
        } catch (DeferredAcknowledgement deferred) {
            return deferred.acknowledgement();
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new MessagingException(
                "Inbox message processing failed",
                "consume",
                "inbox",
                ErrorCategory.RETRYABLE,
                "Retry the delivery or inspect the inbox store.",
                failure
            );
        }
    }

    /** Internal rollback signal that preserves the handler's explicit decision. */
    private static final class DeferredAcknowledgement extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final Acknowledgement acknowledgement;

        private DeferredAcknowledgement(Acknowledgement acknowledgement) {
            super(null, null, false, false);
            this.acknowledgement = acknowledgement;
        }

        private Acknowledgement acknowledgement() {
            return acknowledgement;
        }
    }
}
