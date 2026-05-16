package com.fastorder.inventory.infrastructure.lock;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Abstracción de lock distribuido.
 * Implementado con Redisson (RLock reentrant) sobre Redis.
 *
 * <p>Por qué necesitamos esto además del Optimistic Locking JPA:
 * - El OL lanza OptimisticLockException DESPUÉS de la escritura fallida (col DB).
 * - Este lock previene que dos hilos compitan al reservar el mismo ítem (menor contención).
 * - El OL es el backstop para la ventana entre liberación del lock y commit de la TX.
 */
public interface DistributedLock {

    /**
     * Intenta adquirir el lock. Retorna true si se adquirió dentro de waitTimeMs.
     * El lock expira automáticamente después de leaseTimeMs para evitar deadlocks en crash.
     */
    boolean tryLock(String lockKey, long waitTimeMs, long leaseTimeMs, TimeUnit unit)
            throws InterruptedException;

    default boolean tryLock(String lockKey, long waitTimeMs, long leaseTimeMs)
            throws InterruptedException {
        return tryLock(lockKey, waitTimeMs, leaseTimeMs, TimeUnit.MILLISECONDS);
    }

    /** Libera el lock. Solo libera si el hilo actual es el propietario. */
    void unlock(String lockKey);

    /**
     * Ejecuta {@code action} mientras mantiene el lock.
     * Lanza {@link LockTimeoutException} si no puede adquirirlo.
     */
    <T> T executeWithLock(String lockKey, long waitTimeMs, long leaseTimeMs, Supplier<T> action);
}
