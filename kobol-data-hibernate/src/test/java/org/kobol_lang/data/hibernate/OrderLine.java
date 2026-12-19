package org.kobol_lang.data.hibernate;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.util.Objects;

@Entity
@Table(name = "order_lines")
class OrderLine {

    @Id
    private Long id;

    @Column(name = "sku", nullable = false, length = 32)
    private String sku;

    @Column(name = "quantity", nullable = false)
    private int quantity;

    protected OrderLine() {
    }

    OrderLine(Long id, String sku, int quantity) {
        this.id = Objects.requireNonNull(id, "Id is required");
        this.sku = Objects.requireNonNull(sku, "SKU is required");
        this.quantity = quantity;
    }

    Long getId() {
        return id;
    }

    String getSku() {
        return sku;
    }

    int getQuantity() {
        return quantity;
    }
}
