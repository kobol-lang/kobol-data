package org.kobol_lang.data.hibernate;

import org.kobol_lang.data.jpa.UtcInstantConverter;
import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Convert;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

@Entity
@Table(name = "orders")
class OrderEntity {

    @Id
    private Long id;

    @Version
    @Column(name = "version", nullable = false)
    private long version;

    @Column(name = "code", nullable = false, unique = true, length = 32)
    private String code;

    @Column(name = "total", nullable = false, precision = 19, scale = 4)
    private BigDecimal total;

    @Convert(converter = UtcInstantConverter.class)
    @Column(name = "posted_at", nullable = false)
    private Instant postedAt;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private OrderStatus status;

    @OneToMany(cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.LAZY)
    @JoinColumn(name = "order_id", nullable = false)
    private List<OrderLine> lines = new ArrayList<OrderLine>();

    protected OrderEntity() {
    }

    OrderEntity(Long id, String code, BigDecimal total, Instant postedAt, OrderStatus status) {
        this.id = Objects.requireNonNull(id, "Id is required");
        this.code = Objects.requireNonNull(code, "Code is required");
        this.total = Objects.requireNonNull(total, "Total is required");
        this.postedAt = Objects.requireNonNull(postedAt, "Posted time is required");
        this.status = Objects.requireNonNull(status, "Status is required");
    }

    Long getId() {
        return id;
    }

    long getVersion() {
        return version;
    }

    String getCode() {
        return code;
    }

    BigDecimal getTotal() {
        return total;
    }

    Instant getPostedAt() {
        return postedAt;
    }

    OrderStatus getStatus() {
        return status;
    }

    List<OrderLine> getLines() {
        return Collections.unmodifiableList(lines);
    }

    void addLine(OrderLine line) {
        lines.add(Objects.requireNonNull(line, "Line is required"));
    }

    void changeTotal(BigDecimal value) {
        this.total = Objects.requireNonNull(value, "Total is required");
    }
}
