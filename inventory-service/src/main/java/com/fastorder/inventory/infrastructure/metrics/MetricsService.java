package com.fastorder.inventory.infrastructure.metrics;

import io.micrometer.core.instrument.*;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Métricas Prometheus para inventory-service.
 *
 * <h2>Métricas de negocio</h2>
 * <ul>
 *   <li>{@code inventory_stock_reservations_total{result="success"}} — reservas exitosas</li>
 *   <li>{@code inventory_stock_reservation_failures_total{reason="lock_timeout|optimistic_lock|db_error"}}
 *       — fallos técnicos categorizados por causa</li>
 *   <li>{@code inventory_stock_insufficient_total} — pedidos rechazados por falta de stock</li>
 *   <li>{@code inventory_stock_compensations_total} — liberaciones Saga por cancelación</li>
 *   <li>{@code inventory_already_processed_total} — mensajes duplicados descartados</li>
 * </ul>
 *
 * <h2>Métricas técnicas</h2>
 * <ul>
 *   <li>{@code inventory_lock_timeouts_total} — timeouts Redis</li>
 *   <li>{@code inventory_optimistic_lock_conflicts_total} — conflictos @Version DB</li>
 *   <li>{@code inventory_outbox_published_total} — eventos publicados a RabbitMQ</li>
 *   <li>{@code inventory_outbox_failed_total} — eventos FAILED tras MAX_RETRY_COUNT</li>
 *   <li>{@code inventory_dlq_messages_total} — mensajes a DLQ</li>
 *   <li>{@code rabbitmq_publish_failures_total{service="inventory"}} — fallos de publicación AMQP</li>
 *   <li>{@code inventory_retry_count_total} — intentos de reintento AMQP (backoff exponencial)</li>
 * </ul>
 *
 * <h2>Timers con percentiles y SLOs</h2>
 * <ul>
 *   <li>{@code inventory_processing_time} — tiempo total order.created (lock + DB + outbox).
 *       SLOs: 100ms / 500ms / 1s / 2s / 5s. Percentiles p50/p95/p99. Histogram habilitado.</li>
 *   <li>{@code inventory_lock_wait_time} — tiempo adquiriendo locks Redis. Percentiles p50/p95/p99.</li>
 *   <li>{@code inventory_outbox_relay_duration} — tiempo del relay scheduler. Percentiles p50/p95.</li>
 * </ul>
 *
 * <h2>Gauges (tiempo real)</h2>
 * <ul>
 *   <li>{@code inventory_outbox_pending_count} — eventos PENDING en outbox (alerta si > 500)</li>
 *   <li>{@code inventory_active_reservations} — reservas en procesamiento simultáneo</li>
 * </ul>
 *
 * <h2>Cómo interpretar las métricas</h2>
 * <pre>
 * DEGRADACIÓN DE RENDIMIENTO:
 *   - inventory_processing_time p99 > 5s → cuello de botella en lock Redis o DB lento
 *   - inventory_lock_wait_time p95 > 2s → Redis bajo presión o alta contención de items populares
 *   - inventory_outbox_relay_duration p95 > 1s → RabbitMQ lento o batch demasiado grande
 *
 * RIESGO DE INCONSISTENCIA:
 *   - inventory_optimistic_lock_conflicts_total rate > 10/min → alta concurrencia en mismos items
 *     (los conflictos se reintentan, pero indica contención DB que puede degradar consistencia)
 *   - inventory_lock_timeouts_total rate > 5/min → mensajes yendo a DLQ sin procesar → stock
 *     inconsistente hasta que el operador revise la DLQ manualmente
 *
 * PROBLEMAS DE THROUGHPUT:
 *   - inventory_stock_reservations_total rate bajo pero colas RabbitMQ altas → consumer lento
 *   - inventory_outbox_pending_count creciente → relay scheduler atrasado (RabbitMQ caído?)
 *   - rabbitmq_publish_failures_total rate alto → los eventos del outbox no salen (riesgo at-least-once)
 *
 * CUELLOS DE BOTELLA:
 *   - hikaricp_connections_pending > 0 → pool de DB saturado (aumentar maximum-pool-size)
 *   - inventory_lock_wait_time alto + inventory_lock_timeouts_total bajo → Redis sano pero
 *     procesamiento serial por lock ordering (esperado; revisar si hay items "hot")
 *   - inventory_retry_count_total rate alto → inestabilidad persistente; verificar DB y Redis
 * </pre>
 *
 * <h2>Alertas Grafana recomendadas</h2>
 * <pre>
 * CRÍTICO (page inmediato):
 *   rate(inventory_stock_reservation_failures_total[5m]) * 60 > 5
 *   rate(inventory_lock_timeouts_total[5m]) * 60 > 5
 *   inventory_outbox_pending_count > 500
 *   rate(inventory_optimistic_lock_conflicts_total[5m]) * 60 > 10
 *
 * WARNING (notify, no page):
 *   histogram_quantile(0.99, rate(inventory_processing_time_seconds_bucket[5m])) > 5
 *   rate(inventory_outbox_failed_total[5m]) * 60 > 1
 *   histogram_quantile(0.95, rate(inventory_lock_wait_time_seconds_bucket[5m])) > 2
 * </pre>
 */
@Component
public class MetricsService {

    // ─── Counters — negocio ───────────────────────────────────────────────────

    private final Counter reservationsSuccessTotal;
    private final Counter stockReservationFailuresLockTimeout;
    private final Counter stockReservationFailuresOptimisticLock;
    private final Counter stockReservationFailuresDbError;
    private final Counter stockInsufficientTotal;
    private final Counter compensationsTotal;
    private final Counter alreadyProcessedTotal;

    // ─── Counters — técnicos ──────────────────────────────────────────────────

    private final Counter lockTimeoutsTotal;
    private final Counter optimisticLockConflictsTotal;
    private final Counter outboxPublishedTotal;
    private final Counter outboxFailedTotal;
    private final Counter dlqMessagesTotal;
    private final Counter rabbitMqPublishFailuresTotal;
    private final Counter retryCountTotal;

    // ─── Timers ───────────────────────────────────────────────────────────────

    private final Timer processingTimer;
    private final Timer lockWaitTimer;
    private final Timer outboxRelayTimer;

    // ─── Gauges (thread-safe con AtomicLong) ──────────────────────────────────

    private final AtomicLong pendingOutboxCount          = new AtomicLong(0);
    private final AtomicLong activeConcurrentReservations = new AtomicLong(0);

    public MetricsService(MeterRegistry registry) {
        // ── Negocio ──────────────────────────────────────────────────────────
        this.reservationsSuccessTotal = Counter.builder("inventory_stock_reservations_total")
                .description("Reservas de stock completadas exitosamente")
                .tag("result", "success")
                .register(registry);

        // inventory_stock_reservation_failures_total{reason=X} — categoriza el tipo de fallo
        this.stockReservationFailuresLockTimeout = failureCounter(registry, "lock_timeout");
        this.stockReservationFailuresOptimisticLock = failureCounter(registry, "optimistic_lock");
        this.stockReservationFailuresDbError = failureCounter(registry, "db_error");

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
                .description("Conflictos de Optimistic Lock @Version — contención a nivel DB")
                .register(registry);

        this.outboxPublishedTotal = Counter.builder("inventory_outbox_published_total")
                .description("Eventos publicados exitosamente a RabbitMQ por OutboxRelayScheduler")
                .register(registry);

        this.outboxFailedTotal = Counter.builder("inventory_outbox_failed_total")
                .description("Eventos outbox marcados FAILED tras MAX_RETRY_COUNT intentos")
                .register(registry);

        this.dlqMessagesTotal = Counter.builder("inventory_dlq_messages_total")
                .description("Mensajes enviados a DLQ (no-retryable o reintentos AMQP agotados)")
                .register(registry);

        // rabbitmq_publish_failures_total — fallo AMQP en outbox relay (antes de FAILED)
        this.rabbitMqPublishFailuresTotal = Counter.builder("rabbitmq_publish_failures_total")
                .description("Fallos al publicar a RabbitMQ desde OutboxRelayScheduler — incluye reintentos futuros")
                .tag("service", "inventory")
                .register(registry);

        // inventory_retry_count_total — incrementado cuando el consumer reintenta un mensaje
        this.retryCountTotal = Counter.builder("inventory_retry_count_total")
                .description("Intentos de reintento del interceptor AMQP (backoff exponencial 500ms-2s)")
                .register(registry);

        // ── Timers con SLOs y percentiles ────────────────────────────────────
        // inventory_processing_time — métrica principal de latencia end-to-end
        this.processingTimer = Timer.builder("inventory_processing_time")
                .description("Tiempo total de procesamiento de order.created: lock + DB ops + outbox")
                .publishPercentiles(0.5, 0.95, 0.99)
                .publishPercentileHistogram()
                .serviceLevelObjectives(
                        Duration.ofMillis(100), Duration.ofMillis(500),
                        Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(5))
                .register(registry);

        // inventory_lock_wait_time — aísla la latencia Redis de la latencia total
        this.lockWaitTimer = Timer.builder("inventory_lock_wait_time")
                .description("Tiempo esperando adquirir todos los locks Redis para un pedido")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        // inventory_outbox_relay_duration — salud del scheduler de at-least-once delivery
        this.outboxRelayTimer = Timer.builder("inventory_outbox_relay_duration")
                .description("Tiempo de ejecución del OutboxRelayScheduler por batch (200ms poll)")
                .publishPercentiles(0.5, 0.95)
                .register(registry);

        // ── Gauges ────────────────────────────────────────────────────────────
        Gauge.builder("inventory_outbox_pending_count", pendingOutboxCount, AtomicLong::get)
                .description("Eventos PENDING en outbox — alert si > 500 (relay atrasado o RabbitMQ caído)")
                .register(registry);

        Gauge.builder("inventory_active_reservations", activeConcurrentReservations, AtomicLong::get)
                .description("Reservas de stock en procesamiento simultáneo en esta instancia")
                .register(registry);
    }

    // ─── API pública — negocio ────────────────────────────────────────────────

    public void incrementReservationsSuccess()          { reservationsSuccessTotal.increment(); }
    public void incrementStockReservationFailureLock()  { stockReservationFailuresLockTimeout.increment(); }
    public void incrementStockReservationFailureOL()    { stockReservationFailuresOptimisticLock.increment(); }
    public void incrementStockReservationFailureDb()    { stockReservationFailuresDbError.increment(); }
    public void incrementStockInsufficient()            { stockInsufficientTotal.increment(); }
    public void incrementCompensations()                { compensationsTotal.increment(); }
    public void incrementAlreadyProcessed()             { alreadyProcessedTotal.increment(); }

    // ─── API pública — técnicos ───────────────────────────────────────────────

    public void incrementLockTimeouts()                 { lockTimeoutsTotal.increment(); }
    public void incrementOptimisticLockConflicts()      { optimisticLockConflictsTotal.increment(); }
    public void incrementOutboxPublished()              { outboxPublishedTotal.increment(); }
    public void incrementOutboxFailed()                 { outboxFailedTotal.increment(); }
    public void incrementDlqMessages()                  { dlqMessagesTotal.increment(); }
    public void incrementRabbitMqPublishFailures()      { rabbitMqPublishFailuresTotal.increment(); }
    public void incrementRetryCount()                   { retryCountTotal.increment(); }

    // Alias para compatibilidad con callers que usan el nombre genérico
    public void incrementReservationsFailed()           { stockReservationFailuresDbError.increment(); }

    // ─── API pública — timers y gauges ────────────────────────────────────────

    public void recordLockWaitTime(long durationMs) {
        lockWaitTimer.record(durationMs, TimeUnit.MILLISECONDS);
    }

    public void recordOutboxRelayTime(long durationMs) {
        outboxRelayTimer.record(durationMs, TimeUnit.MILLISECONDS);
    }

    public void setPendingOutboxCount(long count) {
        pendingOutboxCount.set(count);
    }

    public void incrementActiveReservations() {
        activeConcurrentReservations.incrementAndGet();
    }

    public void decrementActiveReservations() {
        activeConcurrentReservations.decrementAndGet();
    }

    public Timer.Sample startSample() {
        return Timer.start();
    }

    public void stopReservationSample(Timer.Sample sample) {
        sample.stop(processingTimer);
    }

    // ─── Helper privado ───────────────────────────────────────────────────────

    private static Counter failureCounter(MeterRegistry registry, String reason) {
        return Counter.builder("inventory_stock_reservation_failures_total")
                .description("Reservas fallidas por error técnico, categorizado por causa")
                .tag("reason", reason)
                .register(registry);
    }
}
