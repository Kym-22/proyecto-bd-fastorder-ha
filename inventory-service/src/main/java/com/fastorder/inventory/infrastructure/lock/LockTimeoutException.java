package com.fastorder.inventory.infrastructure.lock;

public class LockTimeoutException extends RuntimeException {

    public LockTimeoutException(String lockKey, long waitTimeMs) {
        super(String.format("No se pudo adquirir el lock '%s' en %d ms", lockKey, waitTimeMs));
    }
}
