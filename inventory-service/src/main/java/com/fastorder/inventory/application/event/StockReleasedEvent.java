package com.fastorder.inventory.application.event;

import lombok.*;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/** Publicado por inventory-service al liberar stock por cancelación del pedido (compensación Saga). */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class StockReleasedEvent {

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class ReleasedDetail {
        private UUID    menuItemId;
        private Integer quantityReleased;
    }

    private UUID          eventId;
    private UUID          orderId;
    private String        cancellationReason;
    private List<ReleasedDetail> releasedItems;
    private OffsetDateTime occurredAt;
    private String        correlationId;
}
