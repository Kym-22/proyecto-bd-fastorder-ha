package com.fastorder.order.domain.exception;

/**
 * Excepción retryable del order-service.
 *
 * <p>Al propagarse al {@code StatelessRetryOperationsInterceptor}, el mensaje
 * se reintenta hasta 3 veces con backoff exponencial (500ms / 1s / 2s).
 * Tras agotar los reintentos, el recoverer hace NACK → DLQ.
 *
 * <p>Casos que la lanzan:
 * <ul>
 *   <li>OptimisticLockingFailureException (conflicto @Version) — otro nodo procesó primero</li>
 *   <li>TransientDataAccessException — problema transitorio de DB o conexión</li>
 *   <li>Timeout de TX — query lenta o pool agotado</li>
 * </ul>
 */
public class RetryableOrderException extends RuntimeException {

    public RetryableOrderException(String message) {
        super(message);
    }

    public RetryableOrderException(String message, Throwable cause) {
        super(message, cause);
    }
}
