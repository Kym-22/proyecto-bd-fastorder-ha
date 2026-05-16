package com.fastorder.inventory.domain.exception;

import java.util.UUID;

public class InventoryNotFoundException extends RuntimeException {

    public InventoryNotFoundException(UUID menuItemId) {
        super("Ítem de inventario no encontrado para menuItemId=" + menuItemId);
    }
}
