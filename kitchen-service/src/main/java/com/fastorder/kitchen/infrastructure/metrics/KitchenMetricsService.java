package com.fastorder.kitchen.infrastructure.metrics;

import io.micrometer.core.instrument.*;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Métricas Prometheus para kitchen-service.
 *
 * <h2>Métricas de negocio</h2>
 * <ul>
 *   <li>{@code kitchen_tickets_created_total} — tickets creados (order.confirmed procesado)</li>
 *   <li>{@code kitchen_tickets_started_total} — tickets que pasaron IN_QUEUE → IN_PROGRESS</li>
 *   <li>{@code kitchen_tickets_completed_total} — tickets completados → emite order.ready</li>
 *   <li>{@code kitchen_tickets_rejected_total} — tickets rechazados por cocina</li>
 *   <li>{@code kitchen_processing_time_seconds{consumer}} — latencia por consumer AMQP</li>
 * </ul>
 *
 * <h2>Métricas de observabilidad</h2>
 * <ul>
 *   <li>{@code kitchen_consumer_failures_total{consumer, reason}} — fallos clasificados</li>
 *   <li>{@code kitchen_already_processed_total{consumer}} — mensajes idempotentes descartados</li>
 *   <li>{@code kitchen_retry_total{consumer}} — reintentos AMQP</li>
 *   <li>{@code kitchen_dlq_messages_total{consumer}} — mensajes a DLQ</li>
 * </ul>
 *
 * <h2>Métricas de outbox</h2>
 * <ul>
 *   <li>{@code kitchen_outbox_published_total} — eventos publicados a RabbitMQ</li>
 *   <li>{@code kitchen_outbox_failed_total} — eventos FAILED tras MAX_RETRY</li>
 *   <li>{@code kitchen_outbox_pending_count} — gauge: eventos PENDING</li>
 * </ul>
 *
 * <h2>Gauges en tiempo real</h2>
 * <ul>
 *   <li>{@code kitchen_tickets_in_queue} — tickets esperando preparación</li>
 *   <li>{@code kitchen_tickets_in_progress} — tickets en preparación activa</li>
 * </ul>
 *
 * <h2>Alertas sugeridas</h2>
 * <pre>
 *   kitchen_tickets_in_queue > 50 por 5m → cocina sobrecargada
 *   kitchen_outbox_pending_count > 200   → relay atrasado
 *   rate(kitchen_consumer_failures_total{reason="optimistic_lock"}[5m]) > 10/m
 *       → alta contención (muchas réplicas procesando lo mismo)
 * </pre>
 */
@Component
public class KitchenMetricsService {

    private final MeterRegistry registry;

    // ─── Contadores estáticos ────────────────────────────────────────────────

    private final Counter ticketsCreatedTotal;
    private final Counter ticketsStartedTotal;
    private final Counter ticketsCompletedTotal;
    private final Counter ticketsRejectedTotal;
    private final Counter outboxPublishedTotal;
    private final Counter outboxFailedTotal;

    // ─── Gauges ───────────────────────────────────────────────────────────────

    private final AtomicLong outboxPendingCount    = new AtomicLong(0);
    private final AtomicLong ticketsInQueueCount   = new AtomicLong(0);
    private final AtomicLong ticketsInProgressCount = new AtomicLong(0);

    public KitchenMetricsService(MeterRegistry registry) {
        this.registry = registry;

        this.ticketsCreatedTotal = Counter.builder("kitchen_tickets_created_total")
                .description("Tickets de cocina creados a partir de order.confirmed")
                .register(registry);

        this.ticketsStartedTotal = Counter.builder("kitchen_tickets_started_total")
                .description("Tickets que transicionaron IN_QUEUE → IN_PROGRESS")
                .register(registry);

        this.ticketsCompletedTotal = Counter.builder("kitchen_tickets_completed_total")
                .description("Tickets completados — generan order.ready")
                .register(registry);

        this.ticketsRejectedTotal = Counter.builder("kitchen_tickets_rejected_total")
                .description("Tickets rechazados por la cocina")
                .register(registry);

        this.outboxPublishedTotal = Counter.builder("kitchen_outbox_published_total")
                .description("Eventos publicados exitosamente a RabbitMQ")
                .register(registry);

        this.outboxFailedTotal = Counter.builder("kitchen_outbox_failed_total")
                .description("Eventos outbox marcados FAILED tras MAX_RETRY_COUNT")
                .register(registry);

        Gauge.builder("kitchen_outbox_pending_count", outboxPendingCount, AtomicLong::get)
                .description("Eventos PENDING en outbox — alert si > 200")
                .register(registry);

        Gauge.builder("kitchen_tickets_in_queue", ticketsInQueueCount, AtomicLong::get)
                .description("Tickets en IN_QUEUE esperando preparación")
                .register(registry);

        Gauge.builder("kitchen_tickets_in_progress", ticketsInProgressCount, AtomicLong::get)
                .description("Tickets en IN_PROGRESS (cocina activa)")
                .register(registry);
    }

    // ─── Business counters ────────────────────────────────────────────────────

    public void incrementTicketsCreated()   { ticketsCreatedTotal.increment(); }
    public void incrementTicketsStarted()   { ticketsStartedTotal.increment(); }
    public void incrementTicketsCompleted() { ticketsCompletedTotal.increment(); }
    public void incrementTicketsRejected()  { ticketsRejectedTotal.increment(); }

    // ─── Consumer observability ──────────────────────────────────────────────

    public void recordConsumerFailure(String consumer, String reason) {
        registry.counter("kitchen_consumer_failures_total",
                "consumer", consumer,
                "reason",   reason)
                .increment();
    }

    public void recordAlreadyProcessed(String consumer) {
        registry.counter("kitchen_already_processed_total",
                "consumer", consumer)
                .increment();
    }

    public void recordRetry(String consumer) {
        registry.counter("kitchen_retry_total",
                "consumer", consumer)
                .increment();
    }

    public void recordDlqMessage(String consumer) {
        registry.counter("kitchen_dlq_messages_total",
                "consumer", consumer)
                .increment();
    }

    // ─── Timers ───────────────────────────────────────────────────────────────

    public Timer.Sample startTimer() {
        return Timer.start(registry);
    }

    public void stopTimer(Timer.Sample sample, String consumer) {
        sample.stop(registry.timer("kitchen_processing_time_seconds",
                "consumer", consumer));
    }

    public void recordProcessingTime(long durationMs, String consumer) {
        registry.timer("kitchen_processing_time_seconds", "consumer", consumer)
                .record(durationMs, TimeUnit.MILLISECONDS);
    }

    // ─── Outbox ───────────────────────────────────────────────────────────────

    public void incrementOutboxPublished()          { outboxPublishedTotal.increment(); }
    public void incrementOutboxFailed()             { outboxFailedTotal.increment(); }
    public void setPendingOutboxCount(long count)   { outboxPendingCount.set(count); }

    // ─── Queue gauges ─────────────────────────────────────────────────────────

    public void setTicketsInQueueCount(long count)    { ticketsInQueueCount.set(count); }
    public void setTicketsInProgressCount(long count) { ticketsInProgressCount.set(count); }
}
