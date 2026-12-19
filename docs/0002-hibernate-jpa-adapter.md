# Jakarta Persistence adapter (Priority 2)

Status: implemented
Scope: `kobol-data-jpa` contracts and `kobol-data-hibernate` implementation

## Problem

Priority 1 defined one explicit transaction owner and a JDBC adapter. Teams that
already model aggregates as JPA entities still had no Kobol-owned repository
contract. Reaching for Hibernate directly would leak session state, lazy proxies,
and vendor exceptions across the transaction boundary.

## Containment

- Core contracts and the JDBC adapter are unchanged.
- JPA contracts live in a new Java 17 module with no Hibernate dependency.
- Hibernate lives in a second Java 17 module behind the JPA contracts.
- Entities are registered explicitly; the adapter never scans the classpath.
- Flyway remains the schema owner; Hibernate validates, it does not migrate in
  production.

## Root cause

The missing piece was not ORM access. It was an ownership boundary: a repository
must belong to one unit of work, return fully assembled state, and report typed
failures. Without that boundary a lazy proxy or a detached entity can cross into
business code after the transaction ends.

## Corrective choice

1. `JpaRepository<T, I>` extends `AggregateStore<T, I>` and binds to one
   `UnitOfWork`. There is no thread-local entity manager.
2. `FetchPlan` names Java attribute paths and becomes a
   `jakarta.persistence.fetchgraph`.
3. `LoadedState` walks the returned graph before handoff. An uninitialized
   association is a typed `DataAccessException`.
4. `JpaQuery<T>` builds typed criteria. Attribute paths are validated by the JPA
   metamodel; malformed paths fail before execution.
5. A numeric `@Version` is required. `delete` compares the caller's expected
   version. A lost optimistic lock remains `CONCURRENCY`.
6. `HibernateSettingsLoader` reads `[data.hibernate]` from `kobol.toml` and lets
   `KOBOL_DATA_HIBERNATE_*` environment values win. Passwords never enter
   diagnostics.
7. `HibernateErrors` maps Hibernate stale-state failures to the same typed error
   as Jakarta Persistence optimistic failures. This keeps Hibernate types out of
   `kobol-data-jpa`.
8. Savepoints and per-transaction isolation changes are rejected with typed
   errors. Read-only and timeout are supported.

## Verification

- JPA and Hibernate suites run on Java 17 and 21.
- H2 schema is created by Flyway, then Hibernate `VALIDATE` proves the mapping.
- Missing tables fail startup with `ConfigurationException`.
- BigDecimal, UTC instant, enum, and version round-trip.
- A stale delete and a stale merge both fail with `OptimisticLockException`.
- A duplicate key at `flush` fails with a terminal `DataAccessException`.
- A query without a required association fails with the attribute and plan in
  the message.
- The N+1 test asserts one collection fetch and fewer than five prepared
  statements for five orders.
- `verifyNoHibernateReferences` scans `kobol-data-jpa` bytecode; the dependency
  gate rejects a Hibernate artifact.

## Prevention

- A new JPA provider must implement the contracts, not extend them with vendor
  types.
- A repository that can outlive its transaction fails at the boundary.
- A new association on an aggregate makes the fetch plan explicit.
- A new query shape must keep the N+1 guard green.
- A schema change goes through Flyway; Hibernate validation catches drift.

## Non-goals

- No classpath scanning for entities.
- No JPA savepoints or per-transaction isolation changes.
- No collection fetch inside a paged query.
- No real PostgreSQL JPA contract suite in this step.
- No outbox mapping or relay in this step.
