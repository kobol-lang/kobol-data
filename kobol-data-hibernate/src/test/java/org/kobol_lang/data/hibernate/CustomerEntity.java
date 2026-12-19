package org.kobol_lang.data.hibernate;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.util.Objects;

/** Aggregate without lazy associations, used to exercise paging. */
@Entity
@Table(name = "customers")
class CustomerEntity {

    @Id
    private Long id;

    @Version
    @Column(name = "version", nullable = false)
    private long version;

    @Column(name = "name", nullable = false, length = 64)
    private String name;

    protected CustomerEntity() {
    }

    CustomerEntity(Long id, String name) {
        this.id = Objects.requireNonNull(id, "Id is required");
        this.name = Objects.requireNonNull(name, "Name is required");
    }

    Long getId() {
        return id;
    }

    long getVersion() {
        return version;
    }

    String getName() {
        return name;
    }
}
