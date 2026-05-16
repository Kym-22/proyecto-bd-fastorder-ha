package com.fastorder.order.application.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Evento {@code stock.reserved} publicado por inventory-service.
 *
 * <p>Indica que el stock fue reservado exitosamente para todos los ítems del pedido.
 * El order-service debe transicionar el pedido de PENDING → CONFIRMED y publicar
 * {@code order.confirmed} para que kitchen-service cree el ticket de cocina.
 *
 * <p>{@code @JsonIgnoreProperties(ignoreUnknown = true)}: robusto ante campos
 * adicionales que inventory-service pueda agregar en futuras versiones.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class StockReservedEvent {

    private UUID           eventId;
    private UUID           orderId;
    private String         correlationId;
    private OffsetDateTime occurredAt;
    private List<ReservationDetail> reservations;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class ReservationDetail {
        private UUID    menuItemId;
        private String  menuItemName;
        private Integer quantityReserved;
        private Integer quantityRemainingAfter;
    }
}
