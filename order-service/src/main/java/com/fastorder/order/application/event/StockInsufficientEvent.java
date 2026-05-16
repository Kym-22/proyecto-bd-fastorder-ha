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
 * Evento {@code stock.insufficient} publicado por inventory-service.
 *
 * <p>Indica que uno o más ítems no tienen stock suficiente para satisfacer el pedido.
 * El order-service debe transicionar el pedido de PENDING → CANCELLED y publicar
 * {@code order.cancelled}.
 *
 * <p>En este punto NO se ha reservado ningún stock (inventory-service verificó todo
 * antes de reservar), así que no se necesita compensación de inventario.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class StockInsufficientEvent {

    private UUID           eventId;
    private UUID           orderId;
    private String         correlationId;
    private OffsetDateTime occurredAt;
    private List<InsufficientDetail> insufficientItems;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class InsufficientDetail {
        private UUID    menuItemId;
        private String  menuItemName;
        private Integer quantityRequired;
        private Integer quantityAvailable;
    }
}
