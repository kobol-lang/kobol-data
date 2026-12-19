# Kafka messaging (Priority 5)

Status: implemented
Scope: `kobol-data-kafka` (Java 17) and `kobol-data-kafka-8` (Java 8) adapters over the `kobol-data-messaging` contracts

## Problem

Kafka has different failure points from a queue broker. A producer default can
duplicate a record after an internal retry, a consumer default can commit an
offset before the business work is durable, a rebalance can hand a partition to a
second member while the first still runs a handler, and a poison record can stop a
partition forever. The adapter must make each of those choices explicit.

## Containment

- Contracts stay transport-neutral in `kobol-data-messaging`.
- Kafka client types stay inside the Kafka adapters.
- `kobol-data-kafka` compiles for Java 17. `kobol-data-kafka-8` compiles for
  Java 8. No classpath resolves both.
- Every consumer decision is explicit: `ACK`, `RETRY`, or `REJECT`.
- The inbox transaction owns the boundary between business work and offset
  commit.
- Producer idempotence, `acks=all`, manual commits, the assignor, poll bound,
  retry bound, commit timeout, and shutdown timeout are fixed or validated.

## Root cause

An offset is a cursor, not an acknowledgement. Committing it before the business
write allows data loss; committing it before the inbox row allows duplicate
work. A consumer also has no safe retry unless it can seek back to the record it
already read, and no safe poison path unless the record reaches a durable
dead-letter topic before the offset advances.

## Corrective choice

### Module boundary

Two adapter artifacts expose the same public API in the same package:

- `kobol-data-kafka` compiles for Java 17 and pins `kafka-clients 4.4.0`.
- `kobol-data-kafka-8` compiles for Java 8 and pins `kafka-clients 3.9.2`, the
  last client line that supports Java 8. Kafka 4.0 raised the client floor to
  Java 11.

`kobol-data-kafka-8` mirrors the Java 17 source with one API adjustment:
`KafkaConsumer.close(Duration)` replaces `CloseOptions`, which does not exist in
3.9. Headers, retry, dead-letter, rebalance, and shutdown semantics are
identical. Both modules depend on `kobol-data-messaging` and their pinned
`org.apache.kafka:kafka-clients` line.

`verifyKafkaBoundary` fails the build when a Java 8 module declares
`org.kobol-lang.data:kobol-data-kafka`, when one module declares both adapters, when
either jar misses its bytecode floor (61 or 52), or when an adapter resolves a
different client line than its pin. `verifyDependencies` rejects a module whose
runtime classpath resolves both adapters and checks the resolved client version
per adapter.

The 3.9 client works against 4.x brokers: Kafka requires clients at version 2.1
or later. The reverse does not hold for Java 8, because 4.x clients require
Java 11.

### Topic and envelope mapping

`KafkaTopic` holds the topic name and the dead-letter topic name. The default
dead-letter topic is `<topic>.dlq`. Names are bounded and validated before they
reach a client.

`KafkaHeaders` maps an envelope to a record and back:

- the record key is `MessageEnvelope.routingKey`, so records that share a routing
  key share a partition and keep order;
- the record value is the payload;
- `kobol-message-id`, `kobol-correlation-id`, and `kobol-causation-id` mirror
  envelope metadata as headers;
- content type, occurred time, and string headers are preserved; the destination is the record topic.

A missing routing key leaves placement to the broker partitioner, so ordering is
no longer explicit for that message. A record without a message id cannot be
deduplicated and is dead-lettered without calling the handler.

### Producer

`KafkaPublisherSettings` fixes the producer contract:

| Setting | Value | Reason |
| --- | --- | --- |
| `enable.idempotence` | `true` | The producer sequence prevents client-side duplicates after retries |
| `acks` | `all` | A publish is confirmed only by all in-sync replicas |
| `retries` | bounded by `delivery.timeout.ms` | Duplicate-safe retries with a finite end |
| `max.in.flight.requests.per.connection` | `5` | Safe upper bound while idempotence is on |

`publish` waits for the broker confirmation with the configured delivery timeout.
`publishAll` writes records one by one unless a `transactionalId` is set. With a
transactional id, `initTransactions` runs once, the batch is sent inside one
transaction, and a failure aborts it. Consumers use `read_committed` by default,
so records from an aborted transaction are never delivered.

### Consumer transaction and offset order

`KafkaConsumer` owns one `KafkaConsumer` and one polling thread. The processing
thread is also the rebalance thread, so a handler never runs while partitions
move. Scale-out uses more instances in the same group, not more threads in one
instance.

`KafkaConsumer` calls the handler, then commits:

- `ACK` commits the next offset with `commitSync`;
- `REJECT` publishes the record to the dead-letter topic, then commits;
- `RETRY` seeks back to the record offset and keeps the offset uncommitted;
- at the attempt limit, the record goes to the dead-letter topic, then commits.

An `InboxMessageHandler` commits the inbox row and the business rows in one
transaction before `ACK` returns. A crash between the business commit and the
offset commit redelivers the record, and the inbox suppresses the second run. A
crash before the business commit leaves neither the business rows nor the inbox
row.

### Retry and dead letter

Retry is an in-place seek with a bounded backoff. It does not republish to a
retry topic, so a slow record delays its own partition and no other partition.
The retry count is tracked per `topic:partition:offset`. The state is dropped
after a successful commit, a dead-letter publish, or a partition revoke.

The dead-letter record keeps the original payload and headers plus
`kobol-dlq-reason`, `kobol-dlq-attempts`, `kobol-dlq-original-topic`,
`kobol-dlq-original-partition`, `kobol-dlq-original-offset`, and
`kobol-dlq-message-id`. The original offset advances only after the dead-letter
publish is confirmed.

Retry reasons are `max-attempts`, `rejected`, `missing-message-id`, and
`malformed-message`. A typed `MessagingException` with category `TERMINAL` or
`CONFIGURATION` becomes `REJECT`. Every other handler failure becomes `RETRY`.

### Rebalance and duplicate ownership

The consumer subscribes with `CooperativeStickyAssignor`. A cooperative rebalance
revokes only the partitions that move, and the client never assigns one partition
to two members at the same time. On revoke, the adapter commits synchronously and
drops retry state for the revoked partitions. On assign, the client resumes from
the committed offset. A record whose retry state was lost is reprocessed; the
inbox makes that safe.

### Bounds, diagnostics, and shutdown

`max.poll.records` bounds one batch. `maxConsecutiveFailures` bounds repeated
poll, commit, and dead-letter failures. A configuration or terminal failure stops
polling at once; a retryable failure backs off and retries until the bound, then
stops with a typed `MessagingException`. A broker outage therefore stops the
consumer with `RETRYABLE` diagnostics instead of spinning forever.

`close` stops accepting records, calls `wakeup`, joins the polling thread up to
the shutdown timeout, interrupts it, waits one more second, then closes the client
and the dead-letter producer with the configured shutdown timeout. The Java 17
adapter passes `CloseOptions.timeout`; the Java 8 adapter calls `close(Duration)`.
Close is idempotent. `start` after close throws a `TERMINAL` error.

### Outbox bridge

`KafkaOutboxDispatcher` implements `OutboxDispatcher` by converting an
`OutboxMessage` to an envelope and publishing through the idempotent publisher.
It does no database work, matching the relay contract.

## Rejected alternatives

- Auto-commit. It can commit an offset before the handler returns, which loses the
  record on a crash.
- Commit batching across records. It acknowledges records the handler has not
  finished, and it breaks the one-record ordering guarantee.
- Eager rebalancing. It stops every partition to move one, and it can overlap
  ownership during revocation.
- Multiple consumer threads on one `KafkaConsumer`. The client is not thread-safe
  and ordering would be lost.
- `requeue`-style hot retry. A poison record would block the partition with no
  delay and no bound.
- Exactly-once delivery promises. Kafka transactions cover produce, not arbitrary
  database work. The inbox is the idempotency boundary.
- Blocking the polling thread longer than `max.poll.interval.ms`. The handler runs
  inside the poll loop, so a handler must finish within that interval.
- One adapter on `kafka-clients 3.9.2` for every JVM. It would support Java 8 with
  less code, but it would freeze Java 17 and 21 users on a client line that no
  longer matches the current adapter and cannot adopt 4.x-only APIs. The two
  artifacts keep the modern line current; the Java 8 artifact is explicitly
  temporary.

## Verification

Both adapters run the same semantic tests without a broker:

- `KafkaSettingsTest`
- `KafkaHeadersTest`
- `KafkaPublisherTest`
- `KafkaErrorsTest`
- `KafkaDeadLetterTest`
- `KafkaConsumerTest`
- `KafkaInboxMessageTest`
- `KafkaOutboxDispatcherTest`

`KafkaContractTest` runs only when `KOBOL_KAFKA_BOOTSTRAP_SERVERS` is set. It
creates unique topics, then covers:

- publish, consume, and commit only after `ACK`;
- retry until the attempt limit, then dead letter with original metadata;
- reject straight to the dead-letter topic;
- partition order for records that share a routing key;
- two members in one group processing each record once.

CI starts an Apache Kafka service in KRaft mode and sets the variable. Both
adapters run the contract suite against that service: `kafka-clients 4.4.0` and
`kafka-clients 3.9.2` against the same 4.4 broker. The Java 8 module also runs its
tests on Java 17 and 21.

The two jars differ by four empty synthetic accessor classes in the Java 8 build.
Java 8 has no nestmates, so `javac` emits a synthetic bridge for each private
constructor called from a nested builder. Java 11 and later use nest-based access
and need no bridge. The functional class list and behavior are identical.

## Known limits

- Local builds skip the contract test when no broker exists. The mock consumer
  proves adapter decisions, not broker rebalance timing.
- The two adapters share package and class names and are mutually exclusive. A
  classpath that contains both resolves arbitrary duplicates; the build gate
  rejects that shape, but Maven consumers must still choose one coordinate.
- `kobol-data-kafka-8` is frozen on `kafka-clients 3.9.2`. The Kafka project
  deprecated Java 8 support in 3.0 and removed it in 4.0. Drop the Java 8 adapter
  when the last Java 8 consumer moves to Java 11 or later.
- Ordering is per partition and explicit only through the routing key. No global
  order exists.
- The handler runs inside the poll loop and must finish within
  `max.poll.interval.ms`. A long handler triggers a rebalance.
- Retry is in place. A poison record delays its own partition until the attempt
  limit, then moves to the dead-letter topic.
- The adapter does not create topics. Topic creation, partition count, retention,
  and replication belong to deployment tooling.
- Consumer lag, offsets, and dead-letter replay are operator concerns. Replay is
  an explicit action, not automatic.
- Broker authentication and authorization are supplied through client properties;
  the adapter does not manage principals or ACLs.
