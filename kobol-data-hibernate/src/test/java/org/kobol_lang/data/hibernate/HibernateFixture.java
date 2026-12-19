package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.jpa.FetchPlan;
import org.flywaydb.core.Flyway;

import java.util.concurrent.atomic.AtomicInteger;

/** Test harness: one isolated H2 database, Flyway-owned schema, one runtime. */
final class HibernateFixture implements AutoCloseable {
    private static final AtomicInteger SEQUENCE = new AtomicInteger();
    private static final String USER = "sa";
    private static final String PASSWORD = "";

    private final String jdbcUrl;
    private final HibernateRuntime runtime;

    private HibernateFixture(String jdbcUrl, HibernateRuntime runtime) {
        this.jdbcUrl = jdbcUrl;
        this.runtime = runtime;
    }

    static HibernateFixture create() {
        String name = "kobol_jpa_" + System.nanoTime() + "_" + SEQUENCE.incrementAndGet();
        String jdbcUrl = "jdbc:h2:mem:" + name + ";DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE";

        Flyway.configure()
            .dataSource(jdbcUrl, USER, PASSWORD)
            .locations("classpath:db/migration")
            .load()
            .migrate();

        HibernateSettings settings = HibernateSettings.builder()
            .unitName("orders-test")
            .jdbcUrl(jdbcUrl)
            .credentials(USER, PASSWORD)
            .entityClass(OrderEntity.class)
            .entityClass(OrderLine.class)
            .entityClass(CustomerEntity.class)
            .schemaAction(HibernateSettings.SchemaAction.VALIDATE)
            .showSql(false)
            .generateStatistics(true)
            .build();

        return new HibernateFixture(jdbcUrl, new HibernateRuntime(settings));
    }

    String jdbcUrl() {
        return jdbcUrl;
    }

    HibernateRuntime runtime() {
        return runtime;
    }

    FetchPlan lines() {
        return FetchPlan.of("lines");
    }

    @Override
    public void close() {
        runtime.close();
    }
}
