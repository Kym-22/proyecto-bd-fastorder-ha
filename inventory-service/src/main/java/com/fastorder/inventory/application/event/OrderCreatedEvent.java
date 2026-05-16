package com.fastorder.inventory.application.event;

import lombok.*;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Evento publicado por order-service cuando un pedido es creado.
 * El campo eventId garantiza idempotencia: si el mismo mensaje llega dos veces,
 * inventory-service detecta que ya fue procesado y lo ignora.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderCreatedEvent {

    /** UUID único por evento — clave de idempotencia en inventory-service */
    private UUID          eventId;
    private UUID          orderId;
    private UUID          customerId;
    private List<OrderItemData> items;
    private BigDecimal    totalAmount;
    private OffsetDateTime occurredAt;
    private String        correlationId;
}
