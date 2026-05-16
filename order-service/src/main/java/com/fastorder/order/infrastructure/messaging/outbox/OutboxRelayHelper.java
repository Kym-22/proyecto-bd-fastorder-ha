package com.fastorder.order.infrastructure.messaging.outbox;

import com.fastorder.order.domain.model.OutboxEvent;
import com.fastorder.order.domain.repository.OutboxEventRepository;
import com.fastorder.order.infrastructure.messaging.RabbitMQConstants;
import com.fastorder.order.infrastructure.metrics.OrderMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;

/**
 * Helper transaccional del OutboxRelayScheduler.
 *
 * <h2>Por qué existe esta clase separada del Scheduler</h2>
 * Spring implementa {@code @Transactional} vía proxy AOP. Un método
 * {@code @Scheduled} en el mismo bean que {@code @Transactional} funciona
 * correctamente si la llamada viene del scheduler externo, pero tener la
 * lógica aquí clarifica la frontera de TX y facilita el testing.
 *
 * <h2>Por qué la TX envuelve también la publicación a RabbitMQ</h2>
 * {@code SELECT FOR UPDATE SKIP LOCKED} requiere que el lock persista durante
 * toda la operación. Si otra réplica hace el mismo SELECT mientras esta TX
 * sigue abierta, las filas bloqueadas son omitidas (SKIP) → sin duplicados.
 * Al cerrar la TX se libera el lock; como los eventos ya están PUBLISHED,
 * ninguna otra réplica los volvería a seleccionar.
 *
 * <p><b>At-least-once:</b> si el proceso muere después de publicar en RabbitMQ
 * pero antes de hacer COMMIT, la TX se revierte y los eventos siguen PENDING →
 * el próximo ciclo los republica. Los consumers deben ser idempotentes.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelayHelper {

    private final OutboxEventRepository outboxEventRepository;
    private final RabbitTemplate        rabbitTemplate;
    private final OrderMetricsService   metrics;

    private static final int MAX_RETRY_COUNT = 5;

    /**
     * Procesa un lote de eventos PENDING en una sola TX:
     * <ol>
     *   <li>SELECT FOR UPDATE SKIP LOCKED — adquiere lock exclusivo</li>
     *   <li>Para cada evento: publica a RabbitMQ y actualiza estado</li>
     *   <li>COMMIT — libera locks; los eventos ya son PUBLISHED</li>
     * </ol>
     *
     * @param limit máximo de eventos a procesar en este ciclo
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

    /** Cuenta eventos PENDING para actualizar el gauge de Prometheus. */
    public long countPending() {
        return outboxEventRepository.countByStatus("PENDING");
    }
}
