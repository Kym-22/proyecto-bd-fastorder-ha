package com.fastorder.order.domain.exception;

import java.util.UUID;

/**
 * El pedido no existe en la base de datos.
 *
 * <p><b>No-retryable</b>: si el orderId no existe, ningún reintento lo creará.
 * El consumer debe hacer NACK directo → DLQ para análisis manual.
 */
public class OrderNotFoundException extends RuntimeException {

    public OrderNotFoundException(UUID orderId) {
        super("Pedido no encontrado: orderId=" + orderId);
    }
}
