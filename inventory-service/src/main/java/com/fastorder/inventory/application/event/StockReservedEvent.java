package com.fastorder.inventory.application.event;

import lombok.*;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/** Publicado por inventory-service cuando todos los ítems del pedido quedan reservados. */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class StockReservedEvent {

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class ReservationDetail {
        private UUID menuItemId;
        private String menuItemName;
        private Integer quantityReserved;
        private Integer quantityRemainingAfter;
    }

    private UUID          eventId;
    private UUID          orderId;
    private List<ReservationDetail> reservations;
    private OffsetDateTime occurredAt;
    private String        correlationId;
}
