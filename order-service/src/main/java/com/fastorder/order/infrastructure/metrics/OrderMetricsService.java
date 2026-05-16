package com.fastorder.order.infrastructure.metrics;

import com.fastorder.order.domain.model.OrderStatus;
import io.micrometer.core.instrument.*;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Métricas Prometheus para order-service.
 *
 * <h2>Métricas de negocio</h2>
 * <ul>
 *   <li>{@code order_state_transitions_total{from, to}} — transiciones de estado del pedido</li>
 *   <li>{@code order_processing_time_seconds{consumer}} — latencia de procesamiento por consumer</li>
 * </ul>
 *
 * <h2>Métricas técnicas</h2>
 * <ul>
 *   <li>{@code order_consumer_failures_total{consumer, reason}} — fallos por consumer y causa</li>
 *   <li>{@code order_already_processed_total{consumer}} — mensajes idempotentes descartados</li>
 *   <li>{@code order_retry_total{consumer}} — reintentos AMQP por consumer</li>
 *   <li>{@code order_dlq_messages_total{consumer}} — mensajes enviados a DLQ</li>
 *   <li>{@code order_outbox_published_total} — eventos publicados por OutboxRelayScheduler</li>
 *   <li>{@code order_outbox_failed_total} — eventos outbox FAILED tras MAX_RETRY_COUNT</li>
 *   <li>{@code order_outbox_pending_count} — gauge: eventos PENDING en outbox</li>
 * </ul>
 *
 * <h2>Cómo interpretar</h2>
 * <pre>
 * DEGRADACIÓN DE RENDIMIENTO:
 *   - order_processing_time p99 > 3s → OrderSagaService lento (DB o TX larga)
 *   - order_outbox_pending_count creciente → relay atrasado (RabbitMQ caído?)
 *
 * PROBLEMAS DE CONSISTENCIA:
 *   - order_consumer_failures_total{reason=optimistic_lock} > 5/min
 *     → alta contención en mismos pedidos (varias réplicas)
 *   - order_consumer_failures_total{reason=order_not_found} > 0
 *     → evento llega antes de que el pedido se persista (race condition)
 *
 * MONITOREO DE SAGA:
 *   - rate(order_state_transitions_total{to="CONFIRMED"}[5m])
 *     debe ≈ rate(order_state_transitions_total{from="PENDING"}[5m])
 *   - Si hay pedidos en PENDING por > 5min sin transicionar → Saga bloqueada
 * </pre>
 */
@Component
public class OrderMetricsService {

    private final MeterRegistry registry;

    // ─── Counters estáticos (no necesitan tags dinámicos) ────────────────────

    private final Counter outboxPublishedTotal;
    private final Counter outboxFailedTotal;

    // ─── Gauge ────────────────────────────────────────────────────────────────

    private final AtomicLong pendingOutboxCount = new AtomicLong(0);

    public OrderMetricsService(MeterRegistry registry) {
        this.registry = registry;

        this.outboxPublishedTotal = Counter.builder("order_outbox_published_total")
                .description("Eventos publicados exitosamente a RabbitMQ por OutboxRelayScheduler")
                .register(registry);

        this.outboxFailedTotal = Counter.builder("order_outbox_failed_total")
                .description("Eventos outbox marcados FAILED tras MAX_RETRY_COUNT")
                .register(registry);

        Gauge.builder("order_outbox_pending_count", pendingOutboxCount, AtomicLong::get)
                .description("Eventos PENDING en outbox — alert si > 200 (relay atrasado)")
                .register(registry);
    }

    // ─── Transiciones de estado (tags dinámicos) ──────────────────────────────

    /**
     * Registra una transición de estado.
     * Ejemplo: recordStateTransition(PENDING, CONFIRMED)
     * → counter "order_state_transitions_total{from=PENDING, to=CONFIRMED}"
     */
    public void recordStateTransition(OrderStatus from, OrderStatus to) {
        registry.counter("order_state_transitions_total",
                "from", from.name(),
                "to", to.name())
                .increment();
    }

    // ─── Fallos por consumer (tags dinámicos) ────────────────────────────────

    /**
     * @param consumer nombre del consumer (e.g. "stock-reserved", "stock-insufficient")
     * @param reason   causa del fallo (e.g. "optimistic_lock", "order_not_found", "invalid_state")
     */
    public void recordConsumerFailure(String consumer, String reason) {
        registry.counter("order_consumer_failures_total",
                "consumer", consumer,
                "reason", reason)
                .increment();
    }

    // ─── Mensajes idempotentes por consumer ──────────────────────────────────

    public void recordAlreadyProcessed(String consumer) {
        registry.counter("order_already_processed_total",
                "consumer", consumer)
                .increment();
    }

    // ─── Reintentos AMQP por consumer ────────────────────────────────────────

    public void recordRetry(String consumer) {
        registry.counter("order_retry_total",
                "consumer", consumer)
                .increment();
    }

    // ─── Mensajes a DLQ ──────────────────────────────────────────────────────

    public void recordDlqMessage(String consumer) {
        registry.counter("order_dlq_messages_total",
                "consumer", consumer)
                .increment();
    }

    // ─── Timer de procesamiento por consumer ─────────────────────────────────

    /**
     * Cronometra el procesamiento de un consumer.
     * Usar con try-with-resources: {@code try (var t = metrics.startTimer("stock-reserved")) { ... }}
     * O manualmente con {@code Timer.Sample}.
     */
    public Timer.Sample startTimer() {
        return Timer.start(registry);
    }

    public void stopTimer(Timer.Sample sample, String consumer) {
        sample.stop(registry.timer("order_processing_time_seconds",
                "consumer", consumer));
    }

    public void recordProcessingTime(long durationMs, String consumer) {
        registry.timer("order_processing_time_seconds", "consumer", consumer)
                .record(durationMs, TimeUnit.MILLISECONDS);
    }

    // ─── Outbox ───────────────────────────────────────────────────────────────

    public void incrementOutboxPublished()     { outboxPublishedTotal.increment(); }
    public void incrementOutboxFailed()        { outboxFailedTotal.increment(); }

    public void setPendingOutboxCount(long count) {
        pendingOutboxCount.set(count);
    }
}
