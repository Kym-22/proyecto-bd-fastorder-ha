package com.fastorder.inventory.application.dto.response;

import lombok.Builder;
import lombok.Data;

import java.time.OffsetDateTime;
import java.util.UUID;

@Data
@Builder
public class InventoryItemResponse {
    private UUID id;
    private UUID menuItemId;
    private String menuItemName;
    private Integer quantityAvailable;
    private Integer quantityReserved;
    private Integer quantityTotal;
    private String unit;
    private Integer lowStockThreshold;
    private boolean lowStock;
    private OffsetDateTime updatedAt;
}
