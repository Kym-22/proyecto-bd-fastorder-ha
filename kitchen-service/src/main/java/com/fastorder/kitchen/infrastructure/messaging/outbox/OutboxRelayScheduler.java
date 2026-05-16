package com.fastorder.kitchen.infrastructure.messaging.outbox;

import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Scheduler del Outbox Relay — publica eventos pendientes a RabbitMQ.
 *
 * <p>Delega toda la lógica transaccional a {@link OutboxRelayHelper} para
 * evitar el problema de self-invocation con {@code @Transactional}.
 *
 * <p>{@code fixedDelay} (no {@code fixedRate}) garantiza que los ciclos no se
 * solapan si el procesamiento tarda más de 100ms — crucial para evitar que
 * el mismo pod compita consigo mismo por los locks de PostgreSQL.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelayScheduler {

    private final OutboxRelayHelper     relayHelper;
    private final KitchenMetricsService metrics;

    private static final int BATCH_SIZE = 50;

    @Scheduled(fixedDelay = 100)
    public void relay() {
        try {
            int published = relayHelper.processRelayBatch(BATCH_SIZE);

            if (published > 0) {
                log.debug("OutboxRelay[kitchen]: {} eventos publicados", published);
            }

        } catch (Exception e) {
            log.error("OutboxRelay[kitchen]: error inesperado — continuará en el próximo ciclo", e);
        } finally {
            try {
                metrics.setPendingOutboxCount(relayHelper.countPending());
            } catch (Exception gaugeEx) {
                log.debug("OutboxRelay[kitchen]: error actualizando gauge: {}", gaugeEx.getMessage());
            }
        }
    }
}
