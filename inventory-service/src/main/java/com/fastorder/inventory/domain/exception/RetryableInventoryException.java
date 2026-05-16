package com.fastorder.inventory.domain.exception;

/**
 * Excepción para errores transitorios (lock timeout, DB connection, OL conflict).
 * El retry interceptor de AMQP reintentará el mensaje hasta agotar los intentos.
 */
public class RetryableInventoryException extends RuntimeException {

    public RetryableInventoryException(String message) {
        super(message);
    }

    public RetryableInventoryException(String message, Throwable cause) {
        super(message, cause);
    }
}
