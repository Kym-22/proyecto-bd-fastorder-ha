package com.fastorder.order.domain.exception;

import com.fastorder.order.domain.model.OrderStatus;

import java.util.UUID;

/**
 * Transición de estado inválida detectada por la máquina de estados.
 *
 * <p><b>No-retryable</b>: un reintento produciría el mismo error porque el estado
 * del pedido no cambia entre intentos. El mensaje va directamente a DLQ
 * para análisis manual — indica desincronización en la Saga.
 *
 * <p>Ejemplo: recibir {@code kitchen.ticket.created} cuando el pedido ya está
 * en {@code READY} (mensaje llegó fuera de orden).
 */
public class InvalidOrderStateException extends RuntimeException {

    public InvalidOrderStateException(UUID orderId, OrderStatus current, OrderStatus target) {
        super(String.format(
                "Transición inválida para orderId=%s: %s → %s (evento llegó fuera de orden o ya procesado)",
                orderId, current, target));
    }
}
