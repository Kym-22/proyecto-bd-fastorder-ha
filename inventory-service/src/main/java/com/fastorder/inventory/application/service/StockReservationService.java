package com.fastorder.inventory.application.service;

import com.fastorder.inventory.application.event.OrderCancelledEvent;
import com.fastorder.inventory.application.event.OrderCreatedEvent;
import com.fastorder.inventory.application.event.OrderItemData;
import com.fastorder.inventory.application.service.StockReservationTransactionHelper.ReservationOutcome;
import com.fastorder.inventory.domain.exception.RetryableInventoryException;
import com.fastorder.inventory.domain.model.StockReservation;
import com.fastorder.inventory.infrastructure.lock.DistributedLock;
import com.fastorder.inventory.infrastructure.lock.LockTimeoutException;
import com.fastorder.inventory.infrastructure.metrics.MetricsService;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Orquestador de la reserva de stock.
 *
 * <h2>Responsabilidades</h2>
 * <ol>
 *   <li>Coordinar el flujo: pre-check → locks → TX → release locks → métricas.</li>
 *   <li>Adquirir y liberar locks distribuidos Redis <em>fuera</em> de cualquier TX.</li>
 *   <li>Registrar métricas de negocio y técnicas.</li>
 * </ol>
 *
 * <h2>Por qué NO tiene @Transactional</h2>
 * Las transacciones se abren tarde y se cierran temprano. La secuencia correcta es:
 * <pre>
 *   (1) Pre-check lectura rápida   → TX corta READ_COMMITTED
 *   (2) acquireLocks               → SIN TX (sin conexión DB ocupada)
 *   (3) txHelper.executeXxx()      → TX REPEATABLE_READ (DB ops solamente)
 *       TX COMMIT
 *   (4) releaseLocks               → DESPUÉS del commit (sin ventana de inconsistencia)
 * </pre>
 *
 * Si esta clase fuera {@code @Transactional}, la TX se abriría en (1) y una
 * conexión del pool quedaría bloqueada durante los 0-3 segundos de adquisición
 * de locks Redis. Con un pool de 10 conexiones y alta concurrencia, esto sería
 * un cuello de botella severo.
 *
 * <h2>Escalamiento horizontal</h2>
 * Múltiples instancias del servicio compiten por los locks Redis (Redisson usa
 * un nodo Redis compartido). Cada instancia solo procesa un mensaje por ítem
 * a la vez — sin carrera, sin oversell. El UNIQUE constraint de DB es el
 * backstop final contra duplicados que logren pasar el lock.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class StockReservationService {

    private final StockReservationTransactionHelper txHelper;
    private final DistributedLock                   distributedLock;
    private final MetricsService                    metrics;

    // ─── Procesamiento de order.created ──────────────────────────────────────

    /**
     * Procesa un evento order.created con garantías de consistencia enterprise.
     *
     * <p><b>Concurrencia multi-instancia:</b> Si dos réplicas del servicio reciben
     * el mismo mensaje (ej. RabbitMQ re-delivery tras restart), el lock Redis
     * serializa el acceso. La primera en adquirir el lock procesa la reserva;
     * la segunda, al ver el lock liberado y hacer su idempotency check dentro
     * de la TX, encontrará las reservas ya existentes y retornará ALREADY_PROCESSED.
     *
     * <p><b>Fault tolerance:</b> Si el proceso muere con el lock adquirido,
     * Redisson auto-expira el lock tras 15s (leaseTime). El mensaje permanece
     * en RabbitMQ (sin ACK) y será re-entregado.
     */
    public void processOrderCreated(OrderCreatedEvent event) {
        Timer.Sample sample = metrics.startSample();
        String orderId = event.getOrderId().toString();

        // ── 1. Pre-check de idempotencia (TX corta READ_COMMITTED) ───────────
        // Evita la sobrecarga de adquisición de locks si el pedido ya fue procesado.
        // Hay una ventana TOCTOU entre este check y el lock, pero la segunda
        // verificación DENTRO de executeOrderCreated (con REPEATABLE_READ) la cierra.
        if (txHelper.isOrderAlreadyProcessed(event.getOrderId())) {
            log.info("order.created duplicado descartado: orderId={}", orderId);
            metrics.incrementAlreadyProcessed();
            metrics.stopReservationSample(sample);
            return;
        }

        // ── 2. Ordenar por menuItemId — CRÍTICO para prevenir deadlocks ───────
        // Dos pedidos con ítems A y B siempre adquieren el lock de A antes que B.
        // Sin este orden: pedido 1 (A→B) y pedido 2 (B→A) podrían bloquearse mutuamente.
        List<OrderItemData> sortedItems = event.getItems().stream()
                .sorted(Comparator.comparing(OrderItemData::getMenuItemId))
                .collect(Collectors.toList());

        List<String> acquiredLocks = new ArrayList<>();
        metrics.incrementActiveReservations();
        try {
            // ── 3. Adquirir locks Redis FUERA de cualquier TX ─────────────────
            long lockWaitStart = System.currentTimeMillis();
            acquireItemLocks(sortedItems, acquiredLocks);
            metrics.recordLockWaitTime(System.currentTimeMillis() - lockWaitStart);

            // ── 4. Ejecutar lógica transaccional ──────────────────────────────
            // La TX abre aquí (a través del proxy de Spring), hace las ops de DB
            // y hace COMMIT antes de retornar. Luego el finally libera los locks.
            ReservationOutcome outcome = txHelper.executeOrderCreated(event, sortedItems);

            // ── 5. Registrar métricas según el outcome ────────────────────────
            switch (outcome) {
                case STOCK_RESERVED    -> {
                    metrics.incrementReservationsSuccess();
                    log.info("stock.reserved: orderId={} items={}", orderId, sortedItems.size());
                }
                case STOCK_INSUFFICIENT -> {
                    metrics.incrementStockInsufficient();
                    log.warn("stock.insufficient: orderId={}", orderId);
                }
                case ALREADY_PROCESSED  -> {
                    metrics.incrementAlreadyProcessed();
                    log.info("stock: orderId={} — idempotency (TOCTOU) inside TX", orderId);
                }
            }

        } catch (LockTimeoutException e) {
            metrics.incrementLockTimeouts();
            metrics.incrementStockReservationFailureLock();
            throw new RetryableInventoryException(
                    "Lock timeout adquiriendo items para orderId=" + orderId, e);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            metrics.incrementStockReservationFailureDb();
            throw new RetryableInventoryException("Interrupted adquiriendo locks: orderId=" + orderId, e);

        } catch (org.springframework.orm.ObjectOptimisticLockingFailureException e) {
            // OL conflict: otra TX ya modificó el mismo InventoryItem.
            // Es retryable: en el próximo intento veremos el estado actualizado.
            metrics.incrementOptimisticLockConflicts();
            metrics.incrementStockReservationFailureOL();
            throw new RetryableInventoryException(
                    "Optimistic lock conflict para orderId=" + orderId + " — será reintentado", e);

        } finally {
            // Los locks se liberan DESPUÉS de que Spring haya commiteado la TX.
            // Esto elimina la ventana de inconsistencia del diseño anterior.
            releaseLocks(acquiredLocks);
            metrics.decrementActiveReservations();
            metrics.stopReservationSample(sample);
        }
    }

    // ─── Procesamiento de order.cancelled (compensación Saga) ────────────────

    /**
     * Libera el stock reservado al cancelar un pedido.
     * Idempotente: si ya está liberado, retorna silenciosamente.
     *
     * <p>Sigue el mismo patrón: locks fuera de TX → TX → release locks.
     */
    public void processOrderCancelled(OrderCancelledEvent event) {
        String orderId = event.getOrderId().toString();

        // Cargar reservas activas (TX READ_COMMITTED corta)
        List<StockReservation> active = txHelper.findActiveReservations(event.getOrderId());

        if (active.isEmpty()) {
            log.info("order.cancelled: orderId={} — sin reservas activas (ya cancelado o never reserved)",
                    orderId);
            return;
        }

        List<String> acquiredLocks = new ArrayList<>();
        metrics.incrementActiveReservations();
        try {
            long lockStart = System.currentTimeMillis();
            // Locks en mismo orden que al reservar (menuItemId ASC — ya viene ordenado)
            for (StockReservation r : active) {
                String lockKey = buildLockKey(r.getMenuItemId());
                boolean acquired = distributedLock.tryLock(lockKey, 3000, 15000);
                if (!acquired) throw new LockTimeoutException(lockKey, 3000);
                acquiredLocks.add(lockKey);
            }
            metrics.recordLockWaitTime(System.currentTimeMillis() - lockStart);

            boolean released = txHelper.executeOrderCancelled(event, active);

            if (released) {
                metrics.incrementCompensations();
                log.info("stock.released: orderId={} items={}", orderId, active.size());
            }

        } catch (LockTimeoutException e) {
            metrics.incrementLockTimeouts();
            throw new RetryableInventoryException("Lock timeout al cancelar orderId=" + orderId, e);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RetryableInventoryException("Interrupted al cancelar orderId=" + orderId, e);

        } catch (org.springframework.orm.ObjectOptimisticLockingFailureException e) {
            metrics.incrementOptimisticLockConflicts();
            throw new RetryableInventoryException(
                    "OL conflict al cancelar orderId=" + orderId + " — será reintentado", e);

        } finally {
            releaseLocks(acquiredLocks);
            metrics.decrementActiveReservations();
        }
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private void acquireItemLocks(List<OrderItemData> sortedItems, List<String> acquiredLocks)
            throws InterruptedException {
        for (OrderItemData item : sortedItems) {
            String lockKey = buildLockKey(item.getMenuItemId());
            boolean acquired = distributedLock.tryLock(lockKey, 3000, 15000);
            if (!acquired) {
                throw new LockTimeoutException(lockKey, 3000);
            }
            acquiredLocks.add(lockKey);
        }
    }

    private void releaseLocks(List<String> lockKeys) {
        for (int i = lockKeys.size() - 1; i >= 0; i--) {
            try {
                distributedLock.unlock(lockKeys.get(i));
            } catch (Exception e) {
                log.warn("Error liberando lock '{}': {}", lockKeys.get(i), e.getMessage());
            }
        }
    }

    private String buildLockKey(java.util.UUID menuItemId) {
        return "inventory:reserve:" + menuItemId;
    }
}
