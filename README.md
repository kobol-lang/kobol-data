# kobol-data

English-first persistence contracts and optional JDBC adapters for Kobol projects. No Spring, no CDI, and no container.

This repository owns the first five capabilities in the Kobol enterprise plan: the explicit transaction foundation, the Jakarta Persistence repository adapter, the transactional outbox, the RabbitMQ messaging adapter, and the Kafka messaging adapters. It publishes small contracts, a JDBC adapter, JPA and Hibernate adapters, two HikariCP pool adapters, a lease-based outbox relay, a confirmed RabbitMQ publisher and consumer, and an idempotent Kafka publisher and consumer on Java 17 and Java 8 floors.

## Strategy

One explicit transaction owner. Vendor types stay outside every public contract. A repository is valid only for the unit of work that created it.

| Module | JVM floor | Job |
| --- | ---: | --- |
| `kobol-data-core` | Java 8 | Datasource, transaction, unit-of-work, repository, outbox, inbox, and paging ports |
| `kobol-data-jdbc` | Java 8 | JDBC transaction owner, query, stream, batch, offset pagination, outbox and inbox stores, and outbox relay |
| `kobol-data-pool-8` | Java 8 | HikariCP 4 datasource adapter |
| `kobol-data-pool` | Java 17 | HikariCP 7 datasource adapter for Java 17 and 21 |
| `kobol-data-jpa` | Java 17 | Vendor-neutral repository, typed criteria query, fetch plan, and error mapping |
| `kobol-data-hibernate` | Java 17 | Hibernate transaction owner, repository, query, config loader, and statistics |
| `kobol-data-messaging` | Java 8 | Transport-neutral envelope, acknowledgement, publisher, handler, and inbox transaction wrapper |
| `kobol-data-rabbitmq` | Java 8 | Confirmed RabbitMQ publisher, manual-ack consumer, retry, DLQ, and outbox dispatcher |
| `kobol-data-kafka` | Java 17 | Idempotent Kafka publisher, manual-commit consumer, retry, DLQ, and outbox dispatcher |
| `kobol-data-kafka-8` | Java 8 | Same Kafka adapter semantics on the last Java 8-compatible client line |

Core and messaging contracts have no external runtime dependencies. The JDBC and pool modules add only what their adapter needs. HikariCP, PostgreSQL, and H2 types never appear in a core method signature. The JPA contract module compiles against Jakarta Persistence only; Hibernate types stay inside `kobol-data-hibernate`. RabbitMQ types stay inside `kobol-data-rabbitmq`. Kafka types stay inside the Kafka adapter.

Kobol callers use module-owned construction facades:

- `KobolDataPool.create` creates the Hikari adapter.
- `KobolJdbcData` creates transaction, operation, store, and relay adapters.
- `KobolRabbitMq` creates settings, publishers, consumers, and dispatchers.

These facades keep vendor objects inside their owning modules. Kobol applications
do not implement vendor adapter classes or depend on raw SDK construction.

## Module rules

1. `kobol-data-core` stays Java 8 bytecode and must have an empty runtime dependency set.
2. `kobol-data-jdbc` owns the JDBC transaction owner; `kobol-data-hibernate` owns the JPA transaction owner.
3. Pool modules are target-specific adapters, not target-specific repositories.
4. `kobol-data-jpa` must not depend on or reference a Hibernate type.
5. Public errors carry operation, resource, category, remediation, and cause.
6. Every transaction has one owner, one commit point, and one rollback path.
7. Retries are never implicit.
8. An outbox append joins the caller's unit of work. A relay leases with an expiry and checks the lease token on every transition.
9. Ordering is partition-key scoped. There is no global order.
10. Delivery is at least once. A consumer inbox makes the business effect idempotent.
11. `kobol-data-messaging` stays Java 8 bytecode and must have an empty external runtime dependency set.
12. RabbitMQ client types stay inside `kobol-data-rabbitmq`. A consumer acknowledges only after the inbox transaction commits.
13. Kafka client types stay inside the Kafka adapters. A consumer commits an offset only after the inbox transaction commits. A Java 8 module may use `kobol-data-kafka-8`; it never depends on the Java 17 `kobol-data-kafka`. No classpath may contain both adapters.

## Compatibility rule

Use the latest artifact that still supports the target JVM.

| Artifact | Version | Why |
| --- | ---: | --- |
| HikariCP, Java 8 | `4.0.3` | Last HikariCP line that targets Java 8 |
| HikariCP, Java 17 | `7.1.0` | Current Java 17 line |
| PostgreSQL JDBC, test only | `42.7.15` | Real PostgreSQL contract tests |
| PGlite, dev only | `0.6.1` | PostgreSQL 17 in WebAssembly for local tests |
| PGlite socket, dev only | `0.3.1` | JDBC-compatible PostgreSQL wire server |
| H2, test only | `2.2.224` | Java 8-compatible deterministic fixture |
| Jakarta Persistence API | `3.2.0` | Current JPA contract line |
| Hibernate ORM | `7.4.17.Final` | Current Hibernate line on Java 17 |
| TOML parser | `2.2.0` | Reads `kobol.toml` without a framework |
| Flyway | `12.11.0` | Test-only schema ownership for H2 |
| RabbitMQ Java client | `5.38.0` | Current client line; supports Java 8 |
| RabbitMQ mock | `1.2.0` | Deterministic adapter semantics without a broker |
| Kafka clients, Java 17 | `4.4.0` | Current client line; Java 17 module floor |
| Kafka clients, Java 8 | `3.9.2` | Last client line that supports Java 8 |
| JUnit | `5.14.5` | Last JUnit line that runs on the Java 8 gate |
| Gradle | `9.5.1` | Build tooling on JDK 21 |

Pins live in `gradle/libs.versions.toml`. Gradle compiles `kobol-data-core`, `kobol-data-jdbc`, `kobol-data-pool-8`, `kobol-data-messaging`, `kobol-data-rabbitmq`, and `kobol-data-kafka-8` with `options.release.set(8)`. `kobol-data-pool`, `kobol-data-jpa`, `kobol-data-hibernate`, and `kobol-data-kafka` compile with release 17. The test matrix runs each module on its floor and on newer JVMs: 8, 17, and 21 for the Java 8 modules; 17 and 21 for the modern modules.

## Build

```powershell
.\gradlew.bat clean build verifyBytecode --console=plain
```

## Maven Central

Published coordinates use `org.kobol-lang.data`, for example
`org.kobol-lang.data:kobol-data-core`.
Release tags run `.github/workflows/publish-central.yml`.
The namespace, signing key, and Portal token must be configured before the first release.

`verifyBytecode` runs four gates per module:

1. class major version at or below the module floor;
2. jar entries free of Spring, Kotlin, `ru.nsk`, and `module-info.class`;
3. runtime dependencies free of Spring, Kotlin, and `ru.nsk`;
4. no Hibernate bytecode reference in `kobol-data-jpa`.

The gate also rejects any external runtime dependency in `kobol-data-core` and `kobol-data-messaging`, any Hibernate dependency in `kobol-data-jpa`, and the Java 17 Kafka adapter in a Java 8 module. Each Kafka adapter must resolve its pinned client line: `4.4.0` for `kobol-data-kafka`, `3.9.2` for `kobol-data-kafka-8`. `verifyKafkaBoundary` asserts jar major 61 for the Java 17 adapter, jar major 52 for the Java 8 adapter, and rejects both adapters on one classpath.

Publish every module to the local Maven cache:

```powershell
.\gradlew.bat publishToMavenLocal
```

## Transactions

```java
JdbcTransactionManager transactions = new JdbcTransactionManager(dataSource);
JdbcOperations operations = new JdbcOperations();

Order saved = transactions.execute(
    TransactionOptions.builder()
        .name("accept-order")
        .timeout(Duration.ofSeconds(10))
        .build(),
    unitOfWork -> {
        operations.update(unitOfWork,
            "INSERT INTO orders (id, total) VALUES (?, ?)",
            order.getId(), order.getTotal());

        operations.update(unitOfWork,
            "INSERT INTO outbox (id, destination, payload) VALUES (?, ?, ?)",
            messageId, "orders.accepted", payload);

        return order;
    }
);
```

Semantics:

- Normal return commits once. Any exception rolls back.
- `unitOfWork.rollback()` forces rollback without inventing an exception.
- `unitOfWork.markRollbackOnly()` forces rollback while the work returns normally.
- `unitOfWork.commit()` is explicit and fails when the transaction is rollback-only.
- `createSavepoint`, `rollbackTo`, and `releaseSavepoint` are explicit.
- A read-only transaction rejects every write through `JdbcOperations`.
- The default timeout is 30 seconds. `Duration.ZERO` disables it.
- Each call acquires its own connection. No thread-local transaction state exists.
- Business exceptions propagate unchanged after rollback. JDBC failures become typed `DataAccessException` or `TransactionException` values.

## Queries, batches, and streams

```java
List<Order> orders = operations.query(
    unitOfWork,
    "SELECT id, total FROM orders WHERE customer_id = ?",
    mapper,
    customerId
);

int[] counts = operations.batch(
    unitOfWork,
    "INSERT INTO order_line (order_id, sku, quantity) VALUES (?, ?, ?)",
    rows,
    250
);

try (Stream<Order> stream = operations.stream(
        unitOfWork,
        "SELECT id, total FROM orders ORDER BY id",
        mapper,
        500)) {
    stream.forEach(this::handle);
}
```

- Parameters are bound through `PreparedStatement`. SQL text is never built from values.
- `batch` uses one prepared statement and flushes at the requested chunk size.
- `stream` holds its statement open until the stream closes. Use try-with-resources inside the transaction.
- `queryPage` requires a count query and appends `LIMIT ? OFFSET ?`. Use it with PostgreSQL or another dialect that supports that form.
- `queryOne` fails on zero or multiple rows. `queryOptional` fails only on multiple rows.

## Transactional outbox and inbox

Append the event in the same transaction as the business write. If the transaction rolls back, neither row exists. If the commit succeeds, the relay can deliver the event after a restart.

```java
JdbcOutboxStore outbox = new JdbcOutboxStore();

transactions.execute(TransactionOptions.defaults(), unitOfWork -> {
    operations.update(unitOfWork,
        "INSERT INTO orders (id, total) VALUES (?, ?)",
        order.getId(), order.getTotal());

    outbox.append(unitOfWork, OutboxMessage
        .builder("evt-" + order.getId(), "orders.accepted", payload, Instant.now())
        .key(order.getId())
        .contentType("application/json")
        .correlationId(correlationId)
        .aggregate("Order", order.getId(), version)
        .build());

    return order;
});
```

Run the relay with a transport adapter:

```java
try (JdbcOutboxRelay relay = new JdbcOutboxRelay(
        transactions,
        outbox,
        message -> broker.publish(message.getDestination(), message.getPayload()),
        OutboxRelaySettings.defaults())) {
    relay.start();
    // relayOnce() is available for deterministic tests and one-shot jobs
}
```

Consume with the inbox so a redelivered message runs the business work once:

```java
JdbcInboxStore inbox = new JdbcInboxStore();

transactions.execute(TransactionOptions.defaults(), unitOfWork ->
    inbox.apply(unitOfWork, InboxMessage.from(received, Instant.now()), active -> {
        operations.update(active,
            "UPDATE orders SET status = ? WHERE id = ?",
            "ACCEPTED", orderId);
    })
);
```

Semantics:

- `append` uses the caller's connection. No ambient transaction and no thread-local state.
- `lease` claims a bounded batch. A non-expired lease is never returned to another relay.
- `heartbeat` extends the lease only while the caller's lease token still matches.
- `complete` and `fail` are conditional on the lease token. A stale relay cannot complete or fail a message another relay now owns.
- A retryable failure returns the message to `PENDING` with bounded exponential backoff. A terminal failure or the last attempt moves it to `DEAD_LETTER`.
- `replay` moves one dead-letter message back to `PENDING` and resets its attempts.
- `JdbcInboxStore.apply` inserts the message id and runs the work in one transaction. A duplicate id returns `false` and runs nothing. A failed work rolls back both the inbox row and the business rows.
- Ordering is partition-key scoped. A later message for the same key is not claimable while an earlier message for that key is pending or leased. Different keys advance independently.
- Delivery is at least once. The relay's heartbeat keeps a slow delivery alive; a crashed relay leaves an expired lease for the next run.

Flyway owns the schema. Reference DDL and the full rationale are in `docs/0003-transactional-outbox.md`.

## Messaging and RabbitMQ

`kobol-data-messaging` defines one immutable `MessageEnvelope`, the `MessagePublisher`
port, the `MessageConsumer` lifecycle port, and three explicit consumer decisions:
`ACK`, `RETRY`, and `REJECT`. `kobol-data-rabbitmq` maps them to publisher confirms,
manual acknowledgements, a TTL retry queue, and a dead-letter queue. RabbitMQ types
never escape the adapter.

```java
RabbitMqTopology topology = RabbitMqTopology
    .builder("orders", "orders.exchange", "orders.created")
    .retryDelay(Duration.ofSeconds(30))
    .maxAttempts(5)
    .build();
RabbitMqSettings settings = RabbitMqSettings
    .builder(RabbitMqConnectionSettings.fromUri(amqpUri), topology)
    .prefetch(20)
    .concurrency(4)
    .shutdownTimeout(Duration.ofSeconds(30))
    .build();

try (RabbitMqPublisher publisher = new RabbitMqPublisher(settings);
     RabbitMqConsumer consumer = new RabbitMqConsumer(settings,
         new InboxMessageHandler(transactions, inbox, (message, unitOfWork) -> {
             operations.update(unitOfWork,
                 "UPDATE orders SET status = ? WHERE id = ?",
                 "ACCEPTED", message.getId());
             return Acknowledgement.ACK;
         }))) {
    consumer.start();
    publisher.publish(MessageEnvelope.from(outboxMessage));
}
```

Semantics:

- `publish` returns only after a broker confirm and after checking that the mandatory message was routable.
- The consumer uses manual acknowledgement. `ACK` happens only after the inbox row and the business work commit together.
- A duplicate message id is acknowledged without running the work.
- `RETRY` republishes to a TTL retry queue with an incremented `kobol-attempts` header. At the attempt limit, or on `REJECT` or a terminal typed error, the message goes to the dead-letter queue.
- Each consumer channel sets its own prefetch. Concurrency is the number of channels, so outstanding deliveries are bounded by `prefetch * concurrency`.
- `close` stops new deliveries, waits for accepted work up to `shutdownTimeout`, then closes broker resources. If the deadline expires, the handler may finish late; `getInFlight()` reports the remaining count.
- `RabbitMqOutboxDispatcher` bridges `JdbcOutboxRelay` to the confirmed publisher.
- Consumer concurrency does not preserve global order. Ordering remains partition-key scoped at the outbox.

Adapter semantics run against `rabbitmq-mock`. Real-broker acceptance runs only when `KOBOL_RABBITMQ_URL` is set; CI starts a RabbitMQ service. The rationale is in `docs/0004-rabbitmq-messaging.md`.

## Messaging and Kafka

`kobol-data-kafka` maps the same three decisions to Kafka: `ACK` commits the next offset, `RETRY` seeks back and re-delivers, and `REJECT` publishes to the dead-letter topic before the offset advances. The producer is idempotent with `acks=all`. Kafka types never escape the adapter.

```java
KafkaConnectionSettings connection = KafkaConnectionSettings.builder("localhost:9092")
    .clientId("orders-service")
    .build();
KafkaTopic topic = KafkaTopic.builder("orders.events").build();
KafkaPublisherSettings publisherSettings = KafkaPublisherSettings
    .builder(connection, topic)
    .deliveryTimeout(Duration.ofSeconds(15))
    .build();
KafkaConsumerSettings consumerSettings = KafkaConsumerSettings
    .builder(connection, topic, "orders-service")
    .maxAttempts(5)
    .maxConsecutiveFailures(5)
    .build();

try (KafkaPublisher publisher = new KafkaPublisher(publisherSettings);
     KafkaConsumer consumer = new KafkaConsumer(consumerSettings,
         new InboxMessageHandler(transactions, inbox, (message, unitOfWork) -> {
             operations.update(unitOfWork,
                 "UPDATE orders SET status = ? WHERE id = ?",
                 "ACCEPTED", message.getId());
             return Acknowledgement.ACK;
         }))) {
    consumer.start();
    publisher.publish(MessageEnvelope.from(outboxMessage));
}
```

Semantics:

- `enable.idempotence=true` and `acks=all` are fixed. A publish returns only after the broker confirms the record, bounded by `delivery.timeout.ms`.
- A `transactionalId` makes `publishAll` atomic: the batch commits in one Kafka transaction or aborts with no visible record for `read_committed` consumers.
- `enable.auto.commit=false`. The offset commits with `commitSync` only after `ACK`, or after the dead-letter publish is confirmed.
- `RETRY` seeks back to the record offset with bounded backoff. At `maxAttempts`, the record goes to `<topic>.dlq` with reason, attempt count, and original topic, partition, offset, and message id.
- `REJECT`, a terminal or configuration error, and a record without a message id go to the dead-letter topic without running the work.
- One polling thread owns one `KafkaConsumer`, and the rebalance callback runs on that thread. `CooperativeStickyAssignor` prevents two group members from owning one partition at the same time.
- `max.poll.records` bounds a batch. `maxConsecutiveFailures` bounds repeated poll, commit, and dead-letter failures and stops the consumer with a typed `RETRYABLE` diagnostic during a broker outage.
- `close` calls `wakeup`, drains the polling thread up to `shutdownTimeout`, then closes the client and the dead-letter producer. Close is idempotent.
- Ordering is per partition. Records share order only when they share a routing key, which becomes the record key.
- `KafkaOutboxDispatcher` bridges `JdbcOutboxRelay` to the idempotent publisher.

Two artifacts share the same public API and package names:

- `kobol-data-kafka` uses `kafka-clients 4.4.0` and Java 17 bytecode. Default for Java 17 and 21.
- `kobol-data-kafka-8` uses `kafka-clients 3.9.2` and Java 8 bytecode. Use it only when the process cannot move to Java 11 or later.

Resolve exactly one. The gate rejects a module that resolves both. The 3.9 client supports Java 8 and is accepted by 4.x brokers, which require clients at version 2.1 or later. Kafka deprecated Java 8 clients in 3.0 and removed that support in 4.0, so the Java 8 adapter is pinned to the last official line. Treat the modules as mirrors: change both together unless the change depends on a 4.x-only client API.

The handler runs inside the poll loop and must finish within `max.poll.interval.ms`. A long handler triggers a rebalance. The inbox makes the redelivery safe. Semantic tests run without a broker; `KafkaContractTest` runs only when `KOBOL_KAFKA_BOOTSTRAP_SERVERS` is set, and CI starts an Apache Kafka service. The rationale is in `docs/0005-kafka-messaging.md`.

## Data source providers

```java
PoolConfig config = PoolConfig.builder("jdbc:postgresql://localhost:5432/app")
    .username(user)
    .password(password)
    .maximumPoolSize(20)
    .minimumIdle(5)
    .build();

try (DataSourceProvider provider = new HikariDataSourceProvider(config)) {
    JdbcTransactionManager transactions = new JdbcTransactionManager(provider);
    // use transactions
}
```

Java 8 consumers import `org.kobol_lang.data.pool8.HikariDataSourceProvider`. Java 17 and 21 consumers import `org.kobol_lang.data.pool.HikariDataSourceProvider`. Both implement the same core contract.

## Jakarta Persistence repositories

`kobol-data-jpa` publishes repository, query, fetch-plan, error, and UTC mapping contracts without a Hibernate type. `kobol-data-hibernate` implements them.

```java
HibernateSettings settings = HibernateSettingsLoader.load(Path.of("kobol.toml"));

try (HibernateRuntime runtime = new HibernateRuntime(settings)) {
    Order order = runtime.execute(TransactionOptions.defaults(), unitOfWork -> {
        JpaRepository<Order, Long> repository = runtime.repository(
            unitOfWork,
            Order.class,
            Long.class,
            FetchPlan.of("lines")
        );
        return repository.find(orderId).orElseThrow();
    });
}
```

Configuration comes from `kobol.toml`; environment values with the `KOBOL_DATA_HIBERNATE_` prefix win:

```toml
[data.hibernate]
jdbc-url = "jdbc:postgresql://localhost:5432/app"
username = "app"
password = "secret"
entity-classes = ["app.persistence.OrderEntity"]
schema-action = "validate"
show-sql = false
fetch-size = 100
generate-statistics = false
```

Semantics:

- Entity classes are explicit. The adapter never scans the classpath.
- Hibernate owns runtime mapping. Flyway owns schema history. Production uses `schema-action = "validate"`.
- A `FetchPlan` uses Java attribute names and becomes a `jakarta.persistence.fetchgraph`.
- Before a repository returns, it walks the loaded graph. An uninitialized association is a typed `DataAccessException`, never a lazy proxy.
- An aggregate with a lazy association must name that association in the fetch plan. Paged queries reject a plan that fetches a collection; use identifier pages or JDBC for collection reports.
- A numeric `@Version` attribute is required. `save` uses `persist` for a new identifier and `merge` otherwise. `delete` compares the caller's expected version and fails with `OptimisticLockException`.
- `flush()` maps provider failures to typed `DataAccessException`; a lost optimistic lock stays `CONCURRENCY`.
- Read-only transactions reject writes. Transaction timeout is applied. Per-transaction isolation changes and savepoints are unsupported; use the JDBC adapter for those workflows.
- A repository is bound to one unit of work and fails with `TransactionException` after that transaction ends.
- Statistics expose prepared-statement, collection-fetch, query, flush, and transaction counts for N+1 tests.

## Errors

Every typed failure exposes:

| Field | Meaning |
| --- | --- |
| operation | `query`, `update`, `batch`, `find`, `save`, `delete`, `flush`, `page`, `commit`, `acquire`, `create-pool`, `outbox-append`, `outbox-lease`, `outbox-complete`, `outbox-fail`, `outbox-replay`, `inbox-apply`, `publish`, `consume`, `dead-letter`, `start`, `configure` |
| resource | `jdbc`, `jpa`, `outbox`, `inbox`, `rabbitmq`, `kafka`, `configuration` |
| category | `RETRYABLE`, `TERMINAL`, `CONCURRENCY`, `CONFIGURATION` |
| remediation | one safe next action |
| cause | the original failure |

Diagnostics never include SQL parameters, credentials, entity payloads, or message bodies. SQL state `40001` and `40P01` become `CONCURRENCY`. Connection and resource failures become `RETRYABLE`. Integrity and syntax failures become `TERMINAL`.

## Repository ports

`AggregateStore<T, I>` is implemented by `JpaRepository<T, I>` through `kobol-data-hibernate`. `OutboxStore` is implemented by `JdbcOutboxStore`; `InboxStore` is implemented by `JdbcInboxStore`. `OutboxDispatcher` is implemented by `RabbitMqOutboxDispatcher` and `KafkaOutboxDispatcher`. `MessagePublisher` is implemented by `RabbitMqPublisher` and `KafkaPublisher`; `MessageHandler` accepts any business callback, and `InboxMessageHandler` wraps it in the inbox transaction.

`TransactionRuntime`, `UnitOfWork`, `Page`, `PageRequest`, `OutboxMessage`, `OutboxLease`, `InboxMessage`, `MessageEnvelope`, `Acknowledgement`, `MessageWork`, `Failure`, and `OutboxDispatcher` are stable enough for later adapters to lower onto.

## Reference application

`../kobol-capability-examples/order-service` is the first end-to-end consumer of
these modules. It calls the published `0.1.6-SNAPSHOT` artifacts and wires one
JDBC transaction owner, the transactional outbox, the confirmed RabbitMQ
publisher, the lease-based relay, the inbox-backed consumer, and OpenTelemetry
spans. The HTTP layer is the JDK server, not Spring.

Its `OrderSliceIntegrationTest` runs on Testcontainers 2.0.5 with PostgreSQL 17
and RabbitMQ 4.4.1. The tests prove order and outbox commit, rollback when the
outbox append fails, relay delivery, duplicate delivery, retryable failure
rollback, and correlation propagation across the publish and consume boundary.
PGlite remains a local convenience and is not evidence for the broker path.

## PostgreSQL contract tests

`PostgresTransactionContractTest` and `PostgresOutboxContractTest` run only when `KOBOL_PG_URL` is set. The outbox contract covers append, lease, complete, dead-letter, replay, partition-key ordering, and duplicate inbox handling.

### Local PGlite server

PGlite runs PostgreSQL 17 as WebAssembly and exposes the PostgreSQL wire protocol through `@electric-sql/pglite-socket`. Use it for local development when Docker or a PostgreSQL service is unavailable. Do not use it in production.

```powershell
cd dev\pglite
npm install
.\run-contract-tests.ps1
```

The helper starts PGlite on `127.0.0.1:5433`, sets `KOBOL_PG_URL`, runs `PostgresTransactionContractTest`, and always stops the server.

Manual flow:

```powershell
cd dev\pglite
npm install
npm start
```

In a second terminal:

```powershell
$env:KOBOL_PG_URL = "jdbc:postgresql://127.0.0.1:5433/postgres?sslmode=disable&prepareThreshold=0"
$env:KOBOL_PG_USER = "postgres"
$env:KOBOL_PG_PASSWORD = "postgres"
.\gradlew.bat :kobol-data-jdbc:test --console=plain
```

PGlite keeps data in `dev/pglite/.data`. Run `npm run reset` to remove it, or `npm run memory` for a clean in-memory database.

PGlite limitations that affect the URL:

- No TLS. Use `sslmode=disable`.
- One PostgreSQL backend with a connection multiplexer. Use `prepareThreshold=0` so pgjdbc does not reuse server-side prepared statement names across connections.
- Not a production database and not a substitute for the CI PostgreSQL service.

### Real PostgreSQL

```powershell
$env:KOBOL_PG_URL = "jdbc:postgresql://localhost:5432/kobol"
$env:KOBOL_PG_USER = "kobol"
$env:KOBOL_PG_PASSWORD = "kobol"
.\gradlew.bat :kobol-data-jdbc:test --console=plain
```

CI starts a PostgreSQL 17 service and sets the same variables. Local builds without a server skip the class and still run the H2 transaction contract suite.

## Acceptance evidence

| Priority 1 acceptance | Evidence |
| --- | --- |
| Rollback leaves no partial business or outbox records | `JdbcTransactionManagerTest.rollbackLeavesNoBusinessOrOutboxRecord` |
| One transaction without global connection state | `eachTransactionGetsItsOwnConnection` |
| Batch uses one prepared statement and bounded chunks | `JdbcOperations.batch` plus `batchUsesBoundedChunksAndWritesEveryRow` |
| Transaction state cannot leak between threads | `transactionStateDoesNotLeakBetweenThreads` |
| Query parameters never enter SQL by construction | `bindsParametersInsteadOfBuildingSql` |
| Explicit commit, rollback, savepoint, read-only | `JdbcTransactionManagerTest` |
| PostgreSQL contract coverage | `PostgresTransactionContractTest` via PGlite locally and PostgreSQL 17 in CI |

| Priority 2 acceptance | Evidence |
| --- | --- |
| No Hibernate type in Kobol-facing APIs | `verifyNoHibernateReferences` and `verifyDependencies` on `kobol-data-jpa` |
| No lazy proxy leaves the transaction boundary | `rejectsUnloadedAssociationBeforeReturning`, `LoadedState` graph walk |
| N+1 query tests fail the build | `collectionFetchDoesNotProduceNPlusOne` asserts one collection fetch and fewer than five statements |
| BigDecimal, UTC instant, and enum round-trip | `roundTripsBigDecimalInstantEnumAndVersion` |
| Flush failures produce typed Kobol errors | `flushFailureIsTypedDataAccessFailure` |
| Optimistic locking | `staleVersionDeleteFailsTyped`, `concurrentUpdateWithoutFreshVersionFailsTyped` |
| Flyway owns the schema; Hibernate validates it | `HibernateFixture` migrations plus `schemaValidationRejectsMissingTables` |
| Config from `kobol.toml` and environment | `HibernateSettingsLoaderTest` |
| Contract query and paging | `pagesAnAggregateWithoutLazyAssociations`, `typedQueryRejectsUnknownAttribute` |

| Priority 3 acceptance | Evidence |
| --- | --- |
| A crash before commit publishes no event | `JdbcOutboxRelayTest.crashBeforeCommitPublishesNoEvent`, `JdbcOutboxStoreTest.rollbackLeavesNoOutboxRecord` |
| A crash after commit publishes after restart | `JdbcOutboxRelayTest.crashAfterCommitPublishesAfterRestartAndLeaseExpiry` |
| Duplicate delivery executes business work once | `JdbcInboxStoreTest.duplicateDeliveryExecutesBusinessWorkOnce`, `duplicateInsideOneTransactionDoesNotAbortTheTransaction` |
| One stale relay cannot steal an active lease | `JdbcOutboxStoreTest.leaseClaimsOnceAndExpiresForTheNextRelay`, `JdbcOutboxRelayTest.slowDeliveryHeartbeatPreventsAnotherRelayFromStealingTheLease` |
| Ordering is partition-key scoped, never global | `JdbcOutboxStoreTest.orderingIsScopedToPartitionKeyNeverGlobal`, `PostgresOutboxContractTest.orderingIsScopedToPartitionKey` |
| Dead-letter and operator replay | `JdbcOutboxStoreTest.retryableFailureReturnsToPendingThenDeadLetters`, `JdbcOutboxRelayTest.retryableFailureRetriesThenDeadLettersAndReplays` |
| PostgreSQL contract coverage | `PostgresOutboxContractTest` via PGlite and CI PostgreSQL |
| Inbox and business rows roll back together | `JdbcInboxStoreTest.failedWorkRollsBackInboxAndBusinessRows` |

| Priority 4 acceptance | Evidence |
| --- | --- |
| RabbitMQ starts and stops without leaked consumers or channels | `RabbitMqConsumerTest.shutdownWaitsForInFlightWorkThenStops`, `RabbitMqContractTest.publishesConsumesRetriesThenAcknowledges` |
| Ack occurs only after durable business commit | `InboxMessageHandlerTest.acknowledgesOnlyAfterBusinessWorkCommits`, `RabbitMqInboxMessageTest.duplicateDeliveryCommitsBusinessWorkOnceAndAcksBothDeliveries` |
| Nack distinguishes retryable and terminal errors | `RabbitMqConsumerTest.retriesRetryableFailure`, `rejectsTerminalFailureStraightToDeadLetterQueue` |
| Duplicate message IDs are rejected by inbox storage | `RabbitMqInboxMessageTest.duplicateDeliveryCommitsBusinessWorkOnceAndAcksBothDeliveries`, `JdbcInboxStoreTest.duplicateDeliveryExecutesBusinessWorkOnce` |
| Shutdown drains accepted work within a configured deadline | `RabbitMqConsumerTest.shutdownWaitsForInFlightWorkThenStops`, `RabbitMqContractTest.shutdownDrainsAcceptedWorkWithinDeadline` |
| Publisher confirms gate the publish call | `RabbitMqPublisherTest.publishWaitsForConfirmAndPreservesEnvelopeMetadata` |
| Retry and dead-letter topology | `RabbitMqConsumerTest.retryMovesMessageToRetryQueueWithAttemptHeader`, `deadLettersAfterMaxAttempts`, `RabbitMqContractTest.rejectedMessageReachesDeadLetterQueue` |
| Real-broker contract coverage | `RabbitMqContractTest` via `KOBOL_RABBITMQ_URL` and the CI RabbitMQ service |

| Priority 5 acceptance | Evidence |
| --- | --- |
| Kafka offsets commit only after the business commit | `KafkaConsumerTest.offsetCommitsOnlyAfterHandlerAcknowledges`, `KafkaInboxMessageTest.duplicateDeliveryRunsBusinessWorkOnceAndCommitsEachOffset` |
| A rebalance cannot create concurrent duplicate ownership | `KafkaConsumerSettings` uses `CooperativeStickyAssignor`; `KafkaContractTest.twoConsumersInOneGroupProcessEachRecordOnce` |
| A broker outage produces bounded retries and typed diagnostics | `KafkaConsumerTest.configurationFailureStopsThePollingThread`, `repeatedRetryableFailuresStopAfterTheConfiguredBound`, `KafkaErrorsTest` |
| Partition ordering stays explicit | `KafkaHeadersTest`, `KafkaContractTest.sharedRoutingKeyKeepsPartitionOrder` |
| The Java 8 build cannot resolve the Java 17 adapter | `verifyKafkaBoundary` in `verifyBytecode`; Java 8 modules may use `kobol-data-kafka-8` instead |
| The Java 8 adapter keeps the same semantics | `kobol-data-kafka-8` runs the Kafka suite on Java 8, 17, and 21; `verifyKafkaBoundary` asserts jar major 52 |
| Poison messages reach a DLQ with original metadata | `KafkaConsumerTest.maxAttemptsMovesRecordToDeadLetterThenCommits`, `rejectionMovesRecordToDeadLetterThenCommits`, `KafkaDeadLetterTest`, `KafkaContractTest.retriedRecordMovesToDeadLetterWithOriginalMetadata` |
| Shutdown drains accepted work | `KafkaConsumerTest.closeDrainsThePollingThreadAndClosesTheClient` |
| Producer idempotence and acknowledgement policy | `KafkaSettingsTest`, `KafkaPublisherTest` |
| Real-broker contract coverage | `KafkaContractTest` in both adapters via `KOBOL_KAFKA_BOOTSTRAP_SERVERS` and the CI Kafka service |

## Not in this release

- JPA entity mapping for outbox and inbox records.
- Automatic dead-letter replay. Replay is an explicit operator action.
- JPA contract tests against a real PostgreSQL service.
- Rules and telemetry adapters.
- Native Kobol syntax.

Those stay behind their own priorities, RFCs, and failing workload tests.

## License

Eclipse Public License 2.0.
