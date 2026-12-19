# RabbitMQ messaging (Priority 4)

Status: implemented
Scope: `kobol-data-messaging` contracts and `kobol-data-rabbitmq` adapter

## Problem

A database commit and a broker publish are separate systems. A publisher can
return before the broker confirms the message, a consumer can acknowledge before
the business transaction commits, and a retry can duplicate business work. A
consumer also needs bounded resource use and a shutdown path that does not
abandon accepted work.

## Containment

- Contracts stay transport-neutral in `kobol-data-messaging`.
- RabbitMQ client types stay inside `kobol-data-rabbitmq`.
- Every consumer decision is explicit: `ACK`, `RETRY`, or `REJECT`.
- The inbox transaction owns the boundary between business work and
  acknowledgement.
- Prefetch, concurrency, confirm timeout, and shutdown timeout are configured
  values with validated minimums.

## Root cause

At-least-once delivery has no safe acknowledgement point unless the business
effect and the deduplication record commit together. Publisher confirms and
manual acknowledgements alone are not enough; the consumer must also make the
business effect idempotent and must decide retry versus terminal failure with a
typed error category.

## Corrective choice

### Envelope

`MessageEnvelope` carries the message id, destination, routing key, payload,
content type, string headers, occurred time, correlation id, and causation id.
The payload and headers are copied on construction. `MessageEnvelope.from`
lowers an `OutboxMessage`; `toInboxMessage` raises an `InboxMessage`.

`MessageHeaders` defines the `kobol-attempts`, `kobol-message-id`,
`kobol-correlation-id`, and `kobol-causation-id` transport mirrors.

### Publisher

`RabbitMqPublisher` opens one channel in confirm mode. `publish` performs a
mandatory publish, waits for the broker confirm with a bounded timeout, and
fails when the broker returned the message as unroutable. The channel is guarded
by one lock because AMQP channels are not thread-safe.

Publisher failures are `MessagingException` with category `RETRYABLE`. A publish
after `close` is `TERMINAL`.

### Consumer transaction

`InboxMessageHandler` wraps `MessageWork` and an `InboxStore`:

```java
Acknowledgement handle(MessageEnvelope message) {
    transactions.execute(options, unitOfWork -> {
        inbox.apply(unitOfWork, message.toInboxMessage(clock.get()),
            active -> work.handle(message, active));
        return null;
    });
    return Acknowledgement.ACK;
}
```

`MessageWork` receives the active `UnitOfWork`, so business rows and the inbox
row commit or roll back together. A duplicate id returns `ACK` without running
the work. `RETRY` and `REJECT` throw an internal rollback signal, so the inbox
row and business rows are removed and the handler's decision is returned to the
transport.

### Delivery decisions

The RabbitMQ consumer uses manual acknowledgement on every delivery:

- `ACK` calls `basicAck`.
- `REJECT` calls `basicNack` with `requeue=false`, which routes the message to
  the dead-letter exchange.
- `RETRY` checks the `kobol-attempts` header. Below the limit, the message is
  republished to the TTL retry queue with the next attempt count and then the
  original delivery is acknowledged. At the limit, the message is dead-lettered.

An uncaught `KobolDataException` uses its category: `TERMINAL` and
`CONFIGURATION` reject; every other category retries. An untyped failure retries.
A delivery without a message id is dead-lettered without calling the handler.

The retry queue has `x-message-ttl`, `x-dead-letter-exchange`, and
`x-dead-letter-routing-key` set back to the main exchange. The main queue
dead-letters to a separate exchange and queue. All exchanges and queues are
durable.

### Bounds and shutdown

Each concurrent consumer owns one channel and sets its own prefetch. Outstanding
deliveries are bounded by `prefetch * concurrency`. All consumer callbacks for a
channel run on that channel's dispatch thread.

`close` stops accepting new work, cancels consumers, waits for the in-flight
count to reach zero up to the shutdown timeout, then closes the connection and
aborts any remaining channels. If the deadline expires, broker resources are
still released; a slow handler may finish late, and `getInFlight()` reports the
remaining count.

### Outbox bridge

`RabbitMqOutboxDispatcher` implements `OutboxDispatcher` by converting an
`OutboxMessage` to an envelope and publishing through the confirmed publisher.
It does no database work, matching the relay contract.

## Rejected alternatives

- Automatic acknowledgement. It loses the message when the business transaction
  rolls back.
- Broker `basicNack(requeue=true)` for retry. A hot loop starves the queue and
  hides the failure. A TTL retry queue gives a deterministic delay.
- Exactly-once delivery promises. The inbox is the idempotency boundary.
- Storing a `Channel` or `Connection` in a thread-local. Ownership stays with the
  adapter object.
- Unlimited concurrency. Prefetch and channel count are explicit settings.

## Verification

Semantic tests run against `rabbitmq-mock`:

- `MessageEnvelopeTest`
- `InboxMessageHandlerTest`
- `RabbitMqSettingsTest`
- `RabbitMqPublisherTest`
- `RabbitMqConsumerTest`
- `RabbitMqInboxMessageTest`

The mock does not model every broker behavior. `RabbitMqContractTest` runs only
when `KOBOL_RABBITMQ_URL` is set and covers publish, retry back to the main
queue, acknowledgement, rejection to the dead-letter queue, and shutdown drain
against a real broker. CI starts a RabbitMQ service and sets the variable.

## Known limits

- The mock cannot prove absence of leaked broker threads or channels. The
  contract test asserts that no consumers remain after close.
- Consumer concurrency does not preserve global order. Ordering remains
  partition-key scoped at the outbox.
- Retry delay is fixed per topology. There is no exponential backoff inside the
  retry queue; the outbox relay owns publish backoff.
- The adapter does not manage broker users, permissions, or virtual hosts.
