package com.fastorder.inventory.infrastructure.messaging.outbox;

import com.fastorder.inventory.domain.model.OutboxEvent;
import com.fastorder.inventory.domain.repository.OutboxEventRepository;
import com.fastorder.inventory.infrastructure.metrics.MetricsService;
import com.fastorder.inventory.infrastructure.messaging.RabbitMQConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Scheduler que publica los eventos pendientes del Outbox hacia RabbitMQ.
 *
 * <h2>Patrón Outbox — por qué es necesario</h2>
 * <pre>
 *   Sin Outbox:
 *     inventoryService.reserve() → rabbitTemplate.send() → DB commit
 *     Riesgo: el mensaje sale ANTES del commit. Si DB revierte → mensaje huérfano.
 *             Si RabbitMQ está caído → la TX de negocio falla innecesariamente.
 *
 *   Con Outbox:
 *     TX {reserve() + outboxEvent(PENDING)}  ← commit atómico
 *     scheduler → lee PENDING → rabbitTemplate.send() → mark PUBLISHED
 *     Garantía: mensajes salen SOLO después del commit de negocio.
 * </pre>
 *
 * <h2>Garantía at-least-once (no exactly-once)</h2>
 * Si el proceso muere entre el {@code rabbitTemplate.send()} y el {@code saveAll()},
 * el evento queda PENDING y se publica de nuevo en la próxima ejecución.
 * Los consumers downstream son idempotentes (eventId + UNIQUE constraints).
 *
 * <h2>Escalabilidad horizontal</h2>
 * Con múltiples instancias del inventory-service, varias réplicas ejecutarán
 * este scheduler simultáneamente. El {@code SELECT ... LIMIT 100} sin lock
 * puede provocar que dos instancias publiquen el mismo evento.
 *
 * <p>Solución: usar {@code SELECT FOR UPDATE SKIP LOCKED} en PostgreSQL.
 * Ver {@link OutboxEventRepository#findPendingEventsForUpdate()}.
 *
 * <h2>Optimización de performance</h2>
 * <ul>
 *   <li>Batch de 100 eventos por ejecución.</li>
 *   <li>{@code saveAll()} — una sola roundtrip a DB en lugar de N saves individuales.</li>
 *   <li>Separa "publicar" de "actualizar estado" para minimizar tiempo de TX abierta.</li>
 * </ul>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelayScheduler {

    private final OutboxEventRepository outboxEventRepository;
    private final RabbitTemplate        rabbitTemplate;
    private final MetricsService        metrics;

    private static final String EXCHANGE        = RabbitMQConstants.EXCHANGE;
    private static final int    MAX_RETRY_COUNT = 5;
    private static final int    BATCH_SIZE      = 100;

    /**
     * Ejecuta cada 200ms con fixedDelay (no fixedRate) para evitar solapamiento.
     *
     * <p>fixedDelay: la siguiente ejecución inicia 200ms DESPUÉS de que la anterior
     * termine. Con fixedRate, si el batch tarda > 200ms, se solaparían ejecuciones.
     *
     * <p>La TX de solo lectura ({@code findPendingEventsForUpdate}) usa
     * {@code SKIP LOCKED} para que múltiples instancias no compitan por los mismos eventos.
     */
    @Scheduled(fixedDelay = 200)
    public void relay() {
        long startMs = System.currentTimeMillis();

        List<OutboxEvent> pending = fetchPendingWithLock();
        if (pending.isEmpty()) {
            return;
        }

        metrics.setPendingOutboxCount(pending.size()); // gauge update

        log.debug("OutboxRelay — procesando {} eventos", pending.size());

        List<OutboxEvent> toSave  = new ArrayList<>(pending.size());
        int published = 0;
        int failed    = 0;

        // ── Fase 1: publicar (fuera de TX — no queremos una TX abierta durante I/O de red) ──
        for (OutboxEvent event : pending) {
            if (event.getRoutingKey() == null || event.getRoutingKey().isBlank()) {
                event.setStatus("FAILED");
                event.setRetryCount(MAX_RETRY_COUNT);
                metrics.incrementOutboxFailed();
                log.error("Outbox event con routingKey nulo — marcado FAILED: id={}", event.getId());
                toSave.add(event);
                failed++;
                continue;
            }
            try {
                rabbitTemplate.convertAndSend(EXCHANGE, event.getRoutingKey(), event.getPayload());

                event.setStatus("PUBLISHED");
                event.setPublishedAt(OffsetDateTime.now());
                metrics.incrementOutboxPublished();
                published++;

            } catch (Exception e) {
                int retries = event.getRetryCount() + 1;
                event.setRetryCount(retries);
                metrics.incrementRabbitMqPublishFailures(); // cada intento fallido de publicación AMQP

                if (retries >= MAX_RETRY_COUNT) {
                    event.setStatus("FAILED");
                    metrics.incrementOutboxFailed();
                    log.error("Outbox event FAILED tras {} intentos: id={} routingKey={} error={}",
                            MAX_RETRY_COUNT, event.getId(), event.getRoutingKey(), e.getMessage());
                } else {
                    log.warn("Outbox publish error (intento {}/{}): id={} routingKey={} error={}",
                            retries, MAX_RETRY_COUNT, event.getId(), event.getRoutingKey(), e.getMessage());
                }
                failed++;
            }
            toSave.add(event);
        }

        // ── Fase 2: persistir estados en batch (una sola TX corta) ────────────
        persistBatch(toSave);

        long durationMs = System.currentTimeMillis() - startMs;
        metrics.recordOutboxRelayTime(durationMs);

        if (published > 0 || failed > 0) {
            log.info("OutboxRelay: published={} failed={} batchSize={} durationMs={}",
                    published, failed, pending.size(), durationMs);
        }
    }

    /**
     * Lee eventos PENDING usando SELECT FOR UPDATE SKIP LOCKED.
     *
     * <p>SKIP LOCKED (PostgreSQL 9.5+): si otra instancia ya bloqueó un evento,
     * este query lo salta y lee el siguiente disponible. Esto permite que múltiples
     * instancias del servicio procesen el outbox en paralelo sin duplicar publicaciones.
     *
     * <p>TX de READ_COMMITTED es suficiente — queremos ver los commits más recientes.
     */
    @Transactional(isolation = Isolation.READ_COMMITTED)
    protected List<OutboxEvent> fetchPendingWithLock() {
        return outboxEventRepository.findPendingEventsForUpdate(BATCH_SIZE);
    }

    /**
     * Persiste el batch de eventos actualizados (PUBLISHED / FAILED / retry_count).
     * TX corta — solo escrituras, sin lógica de negocio.
     */
    @Transactional(isolation = Isolation.READ_COMMITTED)
    protected void persistBatch(List<OutboxEvent> events) {
        outboxEventRepository.saveAll(events);
    }
}
