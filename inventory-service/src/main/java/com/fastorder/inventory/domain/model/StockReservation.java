package com.fastorder.inventory.domain.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Registro de reservas de stock por pedido.
 * La constraint UNIQUE(order_id, menu_item_id) garantiza idempotencia:
 * si el mismo mensaje OrderCreated llega dos veces, el segundo INSERT falla
 * y el consumer puede ignorarlo con seguridad.
 */
@Entity
@Table(name = "stock_reservations", indexes = {
        @Index(name = "idx_stock_reservations_order_id", columnList = "order_id")
}, uniqueConstraints = {
        @UniqueConstraint(name = "uk_stock_reservation_order_item",
                columnNames = {"order_id", "menu_item_id"})
})
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StockReservation {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(columnDefinition = "uuid", updatable = false, nullable = false)
    private UUID id;

    @Column(name = "order_id", nullable = false, columnDefinition = "uuid")
    private UUID orderId;

    @Column(name = "menu_item_id", nullable = false, columnDefinition = "uuid")
    private UUID menuItemId;

    @Column(nullable = false)
    private Integer quantity;

    @Column(nullable = false, length = 20)
    @Builder.Default
    private String status = "RESERVED";   // RESERVED | RELEASED | CONSUMED

    @CreationTimestamp
    @Column(name = "created_at", updatable = false, nullable = false, columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", nullable = false, columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime updatedAt;
}
