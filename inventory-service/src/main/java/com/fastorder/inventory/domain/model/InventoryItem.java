package com.fastorder.inventory.domain.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Ítem de inventario con optimistic locking.
 *
 * La combinación de:
 *   1. Redis Distributed Lock (adquirido antes de modificar)
 *   2. @Version (garantía a nivel DB)
 * previene que dos procesos descuenten el mismo stock simultáneamente.
 */
@Entity
@Table(name = "inventory_items", indexes = {
        @Index(name = "idx_inventory_menu_item_id", columnList = "menu_item_id", unique = true)
})
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InventoryItem {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(columnDefinition = "uuid", updatable = false, nullable = false)
    private UUID id;

    @Column(name = "menu_item_id", nullable = false, unique = true, columnDefinition = "uuid")
    private UUID menuItemId;

    @Column(name = "menu_item_name", nullable = false, length = 255)
    private String menuItemName;

    @Column(name = "quantity_available", nullable = false)
    @Builder.Default
    private Integer quantityAvailable = 0;

    @Column(name = "quantity_reserved", nullable = false)
    @Builder.Default
    private Integer quantityReserved = 0;

    @Column(nullable = false, length = 20)
    @Builder.Default
    private String unit = "UNIT";

    @Column(name = "low_stock_threshold", nullable = false)
    @Builder.Default
    private Integer lowStockThreshold = 10;

    @Version
    @Column(nullable = false)
    private Long version;

    @UpdateTimestamp
    @Column(name = "updated_at", nullable = false, columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime updatedAt;

    public boolean hasEnoughStock(int required) {
        return this.quantityAvailable >= required;
    }

    public void reserve(int quantity) {
        if (!hasEnoughStock(quantity)) {
            throw new IllegalStateException(
                    "Stock insuficiente: disponible=" + quantityAvailable + ", requerido=" + quantity);
        }
        this.quantityAvailable -= quantity;
        this.quantityReserved += quantity;
    }

    public void releaseReservation(int quantity) {
        this.quantityReserved = Math.max(0, this.quantityReserved - quantity);
        this.quantityAvailable += quantity;
    }

    public boolean isLowStock() {
        return this.quantityAvailable <= this.lowStockThreshold;
    }
}
