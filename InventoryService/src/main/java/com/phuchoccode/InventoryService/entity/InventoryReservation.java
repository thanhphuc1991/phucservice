package com.phuchoccode.InventoryService.entity;

import com.phuchoccode.InventoryService.model.ReservationStatus;
import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inventory_reservation",
        uniqueConstraints = @UniqueConstraint(name = "uk_reservation_order", columnNames = "order_id"))
@Getter
@Setter
@NoArgsConstructor
public class InventoryReservation {

    @Id
    private String id;

    @Column(name = "order_id", nullable = false)
    private String orderId;

    private String productId;
    private int quantity;

    @Enumerated(EnumType.STRING)
    private ReservationStatus status;

    private Instant createdAt;
    private Instant updatedAt;

    public static InventoryReservation reserve(String orderId, String productId, int quantity) {
        var r = new InventoryReservation();
        r.id        = UUID.randomUUID().toString();
        r.orderId   = orderId;
        r.productId = productId;
        r.quantity  = quantity;
        r.status    = ReservationStatus.RESERVED;
        r.createdAt = Instant.now();
        r.updatedAt = r.createdAt;
        return r;
    }

    public void release() {
        this.status    = ReservationStatus.RELEASED;
        this.updatedAt = Instant.now();
    }
}