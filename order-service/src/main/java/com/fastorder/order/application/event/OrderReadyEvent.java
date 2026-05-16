package com.fastorder.order.application.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Evento {@code order.ready} publicado por kitchen-service cuando termina la preparación.
 *
 * <p>El order-service debe transicionar el pedido de IN_PREPARATION → READY.
 * No se escribe ningún evento al outbox: kitchen-service ya lo publicó y
 * notification-service lo captura vía wildcard.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class OrderReadyEvent {

    private UUID           eventId;
    private UUID           orderId;
    private UUID           ticketId;
    private String         correlationId;
    private OffsetDateTime occurredAt;
}
