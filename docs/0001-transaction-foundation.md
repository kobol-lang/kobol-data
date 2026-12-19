# Transaction foundation (Priority 1)

Status: implemented
Scope: `kobol-data` P0 transaction, JDBC, and pool foundation

## Problem

Kobol programs could already call JDBC through Java interop, but nothing defined
who owns a transaction, when it commits, how it rolls back, what a typed failure
looks like, or how parameters reach SQL. That gap produced hidden state,
inconsistent retries, and weak diagnostics.

## Containment

- Existing JDBC and Java interop stay available.
- No Kobol grammar change ships in this step.
- New behavior enters through narrow Java ports.
- Vendor pool, driver, and ORM types stay outside core signatures.

## Root cause

The missing piece was not database access. It was an explicit boundary: one
transaction owner, one unit of work, one commit point, one rollback path, and
typed errors that a caller can act on.

## Corrective choice

1. `TransactionRuntime` owns execute, commit, and rollback; `JdbcTransactionManager` is the JDBC implementation.
2. `UnitOfWork` carries explicit lifecycle and typed resource access.
3. `JdbcTransactionManager` acquires one connection per call and never uses a
   thread-local.
4. `JdbcOperations` binds every value through `PreparedStatement`.
5. `batch` uses one prepared statement and bounded chunks.
6. `stream` uses a fixed fetch size and closes through try-with-resources.
7. SQL state maps to `RETRYABLE`, `CONCURRENCY`, `TERMINAL`, or
   `CONFIGURATION`.
8. HikariCP stays behind `DataSourceProvider` and two target-specific modules.

## Verification

- H2 contract suite runs on Java 8, 17, and 21 for Java 8 modules.
- The modern pool runs on Java 17 and 21.
- PostgreSQL 17 contract suite runs in CI through `KOBOL_PG_URL`.
- The same PostgreSQL contract suite runs locally through PGlite with `dev/pglite/run-contract-tests.ps1`.
- Rollback tests prove that business and outbox rows disappear together.
- Concurrency tests prove that transaction state does not leak between threads.
- Injection tests prove that values never become SQL text.
- Bytecode, jar content, and dependency gates run on every build.

## Prevention

- Core cannot gain an external runtime dependency without failing the gate.
- A new adapter must expose one narrow port, not a mirrored vendor API.
- A new transaction owner must prove rollback, timeout, and thread isolation.
- Native syntax still needs an accepted RFC after the Java facade proves useful.

## Non-goals

- No JPA or Hibernate in this step.
- No outbox relay implementation in this step.
- No broker, rule, or telemetry adapter in this step.
- No promise of exactly-once delivery across a database and a broker.
