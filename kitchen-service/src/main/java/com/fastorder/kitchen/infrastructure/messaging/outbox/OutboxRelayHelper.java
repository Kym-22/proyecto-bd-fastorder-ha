package com.fastorder.kitchen.infrastructure.messaging.outbox;

import com.fastorder.kitchen.domain.model.OutboxEvent;
import com.fastorder.kitchen.domain.repository.OutboxEventRepository;
import com.fastorder.kitchen.infrastructure.messaging.RabbitMQConstants;
import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;

/**
 * Helper transaccional del OutboxRelayScheduler del kitchen-service.
 *
 * <h2>Por qué la TX envuelve también el publish a RabbitMQ</h2>
 * {@code SELECT FOR UPDATE SKIP LOCKED} requiere que el lock persista durante
 * toda la operación. Si Pod A bloquea filas 1-20 dentro de su TX, Pod B las
 * omite automáticamente → sin duplicados. El lock se libera al hacer COMMIT,
 * cuando los eventos ya están marcados como PUBLISHED.
 *
 * <h2>At-least-once delivery</h2>
 * Si el proceso muere tras publicar a RabbitMQ pero antes del COMMIT, la TX
 * se revierte y los eventos vuelven a PENDING → el próximo ciclo los republica.
 * Los consumers deben ser idempotentes (lo son por UNIQUE constraint en el dominio).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelayHelper {

    private final OutboxEventRepository outboxEventRepository;
    private final RabbitTemplate        rabbitTemplate;
    private final KitchenMetricsService metrics;

    private static final int MAX_RETRY_COUNT = 5;

    /**
     * Procesa un lote de eventos PENDING en una sola TX:
     * <ol>
     *   <li>SELECT FOR UPDATE SKIP LOCKED — adquiere lock exclusivo en el lote</li>
     *   <li>Para cada evento: publica a RabbitMQ y marca PUBLISHED</li>
     *   <li>COMMIT — libera locks</li>
     * </ol>
     *
     * @param limit máximo de eventos a procesar por ciclo
     * @return número de eventos publicados exitosamente
     */
    @Transactional
    public int processRelayBatch(int limit) {
        List<OutboxEvent> pending = outboxEventRepository.findPendingEventsForUpdate(limit);

        if (pending.isEmpty()) {
            return 0;
        }

        int publishedCount = 0;

        for (OutboxEvent event : pending) {
            try {
                rabbitTemplate.convertAndSend(
                        RabbitMQConstants.EXCHANGE,
                        event.getRoutingKey(),
                        event.getPayload());

                event.setStatus("PUBLISHED");
                event.setPublishedAt(OffsetDateTime.now());
                outboxEventRepository.save(event);

                metrics.incrementOutboxPublished();
                publishedCount++;

                log.debug("outbox.published: eventId={} type={} rk={}",
                        event.getId(), event.getEventType(), event.getRoutingKey());

            } catch (Exception e) {
                int nextRetry = event.getRetryCount() + 1;
                event.setRetryCount(nextRetry);

                if (nextRetry >= MAX_RETRY_COUNT) {
                    event.setStatus("FAILED");
                    outboxEventRepository.save(event);
                    metrics.incrementOutboxFailed();
                    log.error("outbox.failed: eventId={} type={} tras {} reintentos — error: {}",
                            event.getId(), event.getEventType(), nextRetry, e.getMessage());
                } else {
                    outboxEventRepository.save(event);
                    log.warn("outbox.retry: eventId={} type={} intento {}/{} — error: {}",
                            event.getId(), event.getEventType(), nextRetry, MAX_RETRY_COUNT, e.getMessage());
                }
            }
        }

        return publishedCount;
    }

    /** Cuenta eventos PENDING para el gauge de Prometheus. */
    public long countPending() {
        return outboxEventRepository.countByStatus("PENDING");
    }
}
