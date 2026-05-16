package com.fastorder.kitchen.domain.exception;

import java.util.UUID;

/**
 * Excepción non-retryable: ya existe un ticket para este orderId.
 *
 * <p>Lanzada cuando la capa de servicio detecta un ticket duplicado
 * ANTES de intentar el INSERT (pre-check). Si el duplicado se detecta
 * vía DataIntegrityViolationException (UNIQUE constraint), no se usa esta clase.
 */
public class DuplicateTicketException extends RuntimeException {

    public DuplicateTicketException(UUID orderId) {
        super("Ya existe un ticket de cocina para orderId=" + orderId);
    }
}
