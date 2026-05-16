package com.fastorder.inventory.application.event;

import lombok.*;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/** Publicado por inventory-service cuando uno o más ítems no tienen stock suficiente. */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class StockInsufficientEvent {

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class InsufficientDetail {
        private UUID    menuItemId;
        private String  menuItemName;
        private Integer quantityRequired;
        private Integer quantityAvailable;
    }

    private UUID          eventId;
    private UUID          orderId;
    private List<InsufficientDetail> insufficientItems;
    private OffsetDateTime occurredAt;
    private String        correlationId;
}
