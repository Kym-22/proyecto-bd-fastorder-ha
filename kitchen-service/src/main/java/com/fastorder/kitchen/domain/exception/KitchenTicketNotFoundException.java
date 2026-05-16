package com.fastorder.kitchen.domain.exception;

import java.util.UUID;

/**
 * Excepción non-retryable: el ticket de cocina no existe en la DB.
 *
 * <p>El consumer que captura esta excepción debe hacer NACK inmediato → DLQ,
 * ya que reintentar no cambiará el resultado.
 */
public class KitchenTicketNotFoundException extends RuntimeException {

    public KitchenTicketNotFoundException(UUID ticketId) {
        super("Ticket de cocina no encontrado: ticketId=" + ticketId);
    }

    public KitchenTicketNotFoundException(String message) {
        super(message);
    }
}
