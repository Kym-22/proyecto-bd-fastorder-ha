package com.fastorder.order.infrastructure.messaging.outbox;

import com.fastorder.order.infrastructure.metrics.OrderMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Outbox Relay Scheduler — coordina la publicación de eventos pendientes a RabbitMQ.
 *
 * <h2>Responsabilidades de esta clase</h2>
 * <ul>
 *   <li>Disparar el ciclo de relay cada {@code fixedDelay} ms</li>
 *   <li>Actualizar el gauge de Prometheus con la cuenta de eventos PENDING</li>
 *   <li>Absorber excepciones para evitar que el scheduler se detenga permanentemente</li>
 * </ul>
 *
 * <h2>Lógica de relay en OutboxRelayHelper</h2>
 * Toda la lógica transaccional (SELECT FOR UPDATE SKIP LOCKED + publish + update)
 * vive en {@link OutboxRelayHelper}. Esta clase solo orquesta las llamadas a través
 * del proxy AOP de Spring.
 *
 * <h2>Seguridad multi-instancia</h2>
 * {@code SELECT FOR UPDATE SKIP LOCKED} en PostgreSQL garantiza que cada réplica
 * procese un subconjunto disjunto del outbox. Ver {@link OutboxRelayHelper} para
 * el detalle completo del mecanismo.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelayScheduler {

    private final OutboxRelayHelper   relayHelper;
    private final OrderMetricsService metrics;

    private static final int BATCH_SIZE = 50;

    /**
     * Ciclo principal de relay.
     *
     * <p>{@code fixedDelay} (no {@code fixedRate}) garantiza que los ciclos no
     * se solapan si el procesamiento tarda más de 100ms. Esto es crucial para
     * evitar que múltiples ejecuciones concurrentes del mismo pod compitan
     * por el lock de PostgreSQL.
     */
    @Scheduled(fixedDelay = 100)
    public void relay() {
        try {
            int published = relayHelper.processRelayBatch(BATCH_SIZE);

            if (published > 0) {
                log.debug("OutboxRelay: {} eventos publicados en este ciclo", published);
            }

        } catch (Exception e) {
            log.error("OutboxRelay: error inesperado en ciclo de relay — se continuará en el siguiente ciclo",
                    e);
        } finally {
            // Actualizar gauge fuera de la TX del relay (read-only)
            try {
                metrics.setPendingOutboxCount(relayHelper.countPending());
            } catch (Exception gaugeEx) {
                log.debug("OutboxRelay: no se pudo actualizar gauge PENDING: {}", gaugeEx.getMessage());
            }
        }
    }
}
