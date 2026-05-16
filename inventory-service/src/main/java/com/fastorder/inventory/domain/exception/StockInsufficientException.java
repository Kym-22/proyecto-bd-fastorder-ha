package com.fastorder.inventory.domain.exception;

import java.util.UUID;

public class StockInsufficientException extends RuntimeException {

    private final UUID menuItemId;
    private final int required;
    private final int available;

    public StockInsufficientException(UUID menuItemId, int required, int available) {
        super(String.format("Stock insuficiente para menuItemId=%s: requerido=%d, disponible=%d",
                menuItemId, required, available));
        this.menuItemId = menuItemId;
        this.required   = required;
        this.available  = available;
    }

    public UUID getMenuItemId() { return menuItemId; }
    public int getRequired()    { return required; }
    public int getAvailable()   { return available; }
}
