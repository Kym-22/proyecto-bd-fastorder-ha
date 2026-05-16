package com.fastorder.inventory.infrastructure.metrics;

import io.micrometer.core.instrument.*;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * @deprecated Reemplazado por {@link MetricsService}. Conservado únicamente para
 * compatibilidad binaria con tests unitarios que lo instancian directamente.
 * No es un Spring bean — use {@link MetricsService} para inyección.
 *
 * <p>Métricas Prometheus para inventory-service.
 *
 * <h2>Métricas de negocio</h2>
 * <ul>
 *   <li>{@code inventory_stock_reservations_total} — reservas exitosas / fallidas</li>
 *   <li>{@code inventory_stock_insufficient_total} — pedidos sin stock</li>
 *   <li>{@code inventory_stock_compensations_total} — liberaciones por cancelación</li>
 *   <li>{@code inventory_already_processed_total} — mensajes duplicados descartados</li>
 * </ul>
 *
 * <h2>Métricas técnicas</h2>
 * <ul>
 *   <li>{@code inventory_lock_timeouts_total} — timeouts de lock Redis</li>
 *   <li>{@code inventory_optimistic_lock_conflicts_total} — conflictos de OL</li>
 *   <li>{@code inventory_outbox_published_total} — eventos publicados</li>
 *   <li>{@code inventory_outbox_pending_count} — gauge: eventos pendientes en outbox</li>
 * </ul>
 *
 * <h2>Timers (percentiles p50/p95/p99)</h2>
 * <ul>
 *   <li>{@code inventory_reservation_processing_duration} — tiempo total de procesamiento</li>
 *   <li>{@code inventory_lock_wait_duration} — tiempo esperando locks Redis</li>
 *   <li>{@code inventory_outbox_relay_duration} — tiempo del relay scheduler por batch</li>
 * </ul>
 *
 * <h2>Alertas Grafana recomendadas</h2>
 * <pre>
 *   CRÍTICO:
 *     - inventory_stock_insufficient_total rate(5m) > 20/min  → stock crítico
 *     - inventory_lock_timeouts_total rate(5m) > 5/min         → Redis lento / contención
 *     - inventory_outbox_pending_count > 500                   → relay atrasado
 *     - inventory_optimistic_lock_conflicts_total rate(5m) > 10/min → alta contención DB
 *
 *   WARNING:
 *     - inventory_reservation_processing_duration p99 > 5000ms → latencia alta
 *     - inventory_outbox_failed_total rate(5m) > 1/min          → eventos perdidos
 *     - inventory_lock_wait_duration p95 > 2000ms               → Redis lento
 * </pre>
 */
@Deprecated(since = "2.0", forRemoval = true)
public class InventoryMetrics {

    // ─── Counters — negocio ───────────────────────────────────────────────────

    private final Counter reservationsSuccessTotal;
    private final Counter reservationsFailedTotal;
    private final Counter stockInsufficientTotal;
    private final Counter compensationsTotal;
    private final Counter alreadyProcessedTotal;

    // ─── Counters — técnicos ──────────────────────────────────────────────────

    private final Counter lockTimeoutsTotal;
    private final Counter optimisticLockConflictsTotal;
    private final Counter outboxPublishedTotal;
    private final Counter outboxFailedTotal;
    private final Counter dlqMessagesTotal;

    // ─── Timers ───────────────────────────────────────────────────────────────

    private final Timer reservationProcessingTimer;
    private final Timer lockWaitTimer;
    private final Timer outboxRelayTimer;

    // ─── Gauges (valores actuales) ────────────────────────────────────────────

    /** Eventos pendientes en outbox — actualizado externamente por el scheduler */
    private final AtomicLong pendingOutboxCount = new AtomicLong(0);

    public InventoryMetrics(MeterRegistry registry) {
        // ── Negocio ──────────────────────────────────────────────────────────
        this.reservationsSuccessTotal = counter(registry,
                "inventory_stock_reservations_total", "result", "success",
                "Reservas de stock completadas exitosamente");

        this.reservationsFailedTotal = counter(registry,
                "inventory_stock_reservations_total", "result", "failure",
                "Reservas fallidas por error técnico (lock timeout, OL conflict, DB error)");

        this.stockInsufficientTotal = Counter.builder("inventory_stock_insufficient_total")
                .description("Pedidos rechazados porque uno o más ítems no tienen stock suficiente")
                .register(registry);

        this.compensationsTotal = Counter.builder("inventory_stock_compensations_total")
                .description("Liberaciones de stock por cancelación de pedido (Saga compensation)")
                .register(registry);

        this.alreadyProcessedTotal = Counter.builder("inventory_already_processed_total")
                .description("Mensajes order.created duplicados detectados y descartados (idempotencia)")
                .register(registry);

        // ── Técnicos ─────────────────────────────────────────────────────────
        this.lockTimeoutsTotal = Counter.builder("inventory_lock_timeouts_total")
                .description("Timeouts al intentar adquirir locks distribuidos Redis")
                .register(registry);

        this.optimisticLockConflictsTotal = Counter.builder("inventory_optimistic_lock_conflicts_total")
                .description("Conflictos de Optimistic Lock @Version — concurrencia DB nivel")
                .register(registry);

        this.outboxPublishedTotal = Counter.builder("inventory_outbox_published_total")
                .description("Eventos publicados exitosamente a RabbitMQ por OutboxRelayScheduler")
                .register(registry);

        this.outboxFailedTotal = Counter.builder("inventory_outbox_failed_total")
                .description("Eventos outbox marcados FAILED tras MAX_RETRY_COUNT intentos")
                .register(registry);

        this.dlqMessagesTotal = Counter.builder("inventory_dlq_messages_total")
                .description("Mensajes enviados a DLQ (no-retryable o reintentos agotados)")
                .register(registry);

        // ── Timers con percentiles para SLOs ─────────────────────────────────
        this.reservationProcessingTimer = Timer.builder("inventory_reservation_processing_duration")
                .description("Tiempo total de procesamiento de un order.created (lock + DB + outbox)")
                .publishPercentiles(0.5, 0.95, 0.99)
                .publishPercentileHistogram()
                .register(registry);

        this.lockWaitTimer = Timer.builder("inventory_lock_wait_duration")
                .description("Tiempo esperando adquirir todos los locks Redis para un pedido")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        this.outboxRelayTimer = Timer.builder("inventory_outbox_relay_duration")
                .description("Tiempo de ejecución del OutboxRelayScheduler por batch de eventos")
                .publishPercentiles(0.5, 0.95)
                .register(registry);

        // ── Gauge: eventos pendientes ─────────────────────────────────────────
        Gauge.builder("inventory_outbox_pending_count", pendingOutboxCount, AtomicLong::get)
                .description("Número actual de eventos en estado PENDING en el outbox — "
                        + "alert si > 500 indica que el relay scheduler está rezagado")
                .register(registry);
    }

    // ─── API pública ──────────────────────────────────────────────────────────

    public void incrementReservationsSuccess()        { reservationsSuccessTotal.increment(); }
    public void incrementReservationsFailed()         { reservationsFailedTotal.increment(); }
    public void incrementStockInsufficient()          { stockInsufficientTotal.increment(); }
    public void incrementCompensations()              { compensationsTotal.increment(); }
    public void incrementAlreadyProcessed()           { alreadyProcessedTotal.increment(); }
    public void incrementLockTimeouts()               { lockTimeoutsTotal.increment(); }
    public void incrementOptimisticLockConflicts()    { optimisticLockConflictsTotal.increment(); }
    public void incrementOutboxPublished()            { outboxPublishedTotal.increment(); }
    public void incrementOutboxFailed()               { outboxFailedTotal.increment(); }
    public void incrementDlqMessages()                { dlqMessagesTotal.increment(); }

    public void recordLockWaitTime(long durationMs) {
        lockWaitTimer.record(durationMs, TimeUnit.MILLISECONDS);
    }

    public void recordOutboxRelayTime(long durationMs) {
        outboxRelayTimer.record(durationMs, TimeUnit.MILLISECONDS);
    }

    public void setPendingOutboxCount(long count) {
        pendingOutboxCount.set(count);
    }

    public Timer.Sample startSample() {
        return Timer.start();
    }

    public void stopReservationSample(Timer.Sample sample) {
        sample.stop(reservationProcessingTimer);
    }

    // ─── Factory helper ───────────────────────────────────────────────────────

    private static Counter counter(MeterRegistry registry, String name, String tagKey,
                                    String tagValue, String description) {
        return Counter.builder(name)
                .description(description)
                .tag(tagKey, tagValue)
                .register(registry);
    }
}
