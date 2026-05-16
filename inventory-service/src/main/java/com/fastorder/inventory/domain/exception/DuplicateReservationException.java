package com.fastorder.inventory.domain.exception;

import java.util.UUID;

public class DuplicateReservationException extends RuntimeException {

    public DuplicateReservationException(UUID orderId, UUID menuItemId) {
        super(String.format("Reserva duplicada: orderId=%s, menuItemId=%s — ya procesada",
                orderId, menuItemId));
    }
}
