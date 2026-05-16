package com.fastorder.inventory.infrastructure.lock;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Implementación de {@link DistributedLock} usando Redisson RLock.
 *
 * <p>RLock es reentrant: el mismo hilo puede adquirirlo varias veces sin bloquearse.
 * La llave de lock se almacena en Redis con TTL = leaseTimeMs para auto-expirar
 * en caso de crash del proceso propietario.
 *
 * <p>Uso del ConcurrentHashMap local: mantiene referencias a los RLock activos
 * para poder liberar correctamente en {@link #unlock}. Redisson garantiza que
 * {@code unlock()} lanza excepción si el hilo actual no es el propietario.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class RedissonDistributedLock implements DistributedLock {

    private final RedissonClient redissonClient;

    // Prefijo para namespacing de locks en Redis
    private static final String LOCK_PREFIX = "fastorder:lock:";

    // Caché local de RLock activos para release seguro
    private final ConcurrentHashMap<String, RLock> activeLocks = new ConcurrentHashMap<>();

    @Override
    public boolean tryLock(String lockKey, long waitTimeMs, long leaseTimeMs, TimeUnit unit)
            throws InterruptedException {
        String fullKey = LOCK_PREFIX + lockKey;
        RLock lock = redissonClient.getLock(fullKey);

        boolean acquired = lock.tryLock(waitTimeMs, leaseTimeMs, unit);
        if (acquired) {
            activeLocks.put(lockKey, lock);
            log.debug("Lock adquirido: key={} thread={}", fullKey, Thread.currentThread().getName());
        } else {
            log.warn("Lock timeout: key={} waitTime={}ms", fullKey, waitTimeMs);
        }
        return acquired;
    }

    @Override
    public void unlock(String lockKey) {
        String fullKey = LOCK_PREFIX + lockKey;
        RLock lock = activeLocks.remove(lockKey);

        if (lock == null) {
            // Puede pasar si nunca se adquirió o ya fue liberado
            log.debug("Unlock ignorado — lock no encontrado en caché local: key={}", fullKey);
            return;
        }

        try {
            // isHeldByCurrentThread: previene IllegalMonitorStateException si otro hilo libera
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
                log.debug("Lock liberado: key={}", fullKey);
            } else {
                log.warn("Unlock ignorado — lock no pertenece al hilo actual: key={}", fullKey);
            }
        } catch (Exception e) {
            // En caso de desconexión de Redis, logueamos pero no fallamos
            // El TTL del lock hará que expire automáticamente
            log.error("Error al liberar lock: key={} error={}", fullKey, e.getMessage());
        }
    }

    @Override
    public <T> T executeWithLock(String lockKey, long waitTimeMs, long leaseTimeMs, Supplier<T> action) {
        try {
            boolean acquired = tryLock(lockKey, waitTimeMs, leaseTimeMs);
            if (!acquired) {
                throw new LockTimeoutException(lockKey, waitTimeMs);
            }
            try {
                return action.get();
            } finally {
                unlock(lockKey);
            }
        } catch (LockTimeoutException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LockTimeoutException(lockKey, waitTimeMs);
        }
    }
}
