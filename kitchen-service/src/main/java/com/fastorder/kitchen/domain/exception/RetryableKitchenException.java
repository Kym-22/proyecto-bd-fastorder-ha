package com.fastorder.kitchen.domain.exception;

/**
 * Excepción retryable para el kitchen-service.
 *
 * <p>El retry interceptor de Spring AMQP reintenta el mensaje hasta MAX_ATTEMPTS
 * veces con backoff exponencial. Al agotarlos, el mensaje va al DLQ.
 *
 * <p>Usada para: conflictos de Optimistic Locking, errores transitorios de DB,
 * fallos de serialización JSON.
 */
public class RetryableKitchenException extends RuntimeException {

    public RetryableKitchenException(String message) {
        super(message);
    }

    public RetryableKitchenException(String message, Throwable cause) {
        super(message, cause);
    }
}
