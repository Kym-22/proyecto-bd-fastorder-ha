package com.fastorder.order.application.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Evento {@code kitchen.ticket.created} publicado por kitchen-service.
 *
 * <p>Indica que kitchen-service creó un ticket de preparación para el pedido.
 * El order-service debe:
 * <ol>
 *   <li>Transicionar el pedido de CONFIRMED → IN_PREPARATION</li>
 *   <li>Guardar el {@code ticketId} como referencia externa</li>
 * </ol>
 *
 * <p>No se escribe ningún evento al outbox en esta transición: kitchen-service
 * ya publicó el evento. Notification-service lo captura vía wildcard {@code #}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class KitchenTicketCreatedEvent {

    private UUID           eventId;
    private UUID           orderId;
    private UUID           ticketId;       // ID interno del KitchenTicket
    private String         correlationId;
    private OffsetDateTime occurredAt;
}
