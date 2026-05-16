package com.fastorder.kitchen.application.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Evento {@code order.confirmed} publicado por order-service vía outbox.
 *
 * <p>Contiene los ítems con nombre y precio snapshot — kitchen-service NO
 * necesita consultar menu-service para mostrar qué preparar.
 *
 * <p>{@code @JsonIgnoreProperties(ignoreUnknown = true)}: robusto ante campos
 * adicionales que order-service pueda agregar en futuras versiones.
 *
 * <p>El payload fue construido en {@code OrderSagaService.buildOrderConfirmedPayload()}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class OrderConfirmedEvent {

    private UUID           eventId;
    private UUID           orderId;
    private UUID           customerId;
    private BigDecimal     totalAmount;
    private String         currency;
    private String         notes;
    private String         correlationId;
    private OffsetDateTime occurredAt;
    private List<OrderItemDto> items;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class OrderItemDto {
        private UUID       menuItemId;
        private String     menuItemName;
        private Integer    quantity;
        private BigDecimal unitPrice;
    }
}
