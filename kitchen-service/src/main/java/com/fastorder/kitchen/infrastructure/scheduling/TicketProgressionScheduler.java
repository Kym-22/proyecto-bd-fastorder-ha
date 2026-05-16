package com.fastorder.kitchen.infrastructure.scheduling;

import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Scheduler de progresión de tickets — simula el trabajo de cocina.
 *
 * <h2>Flujo de estados automático</h2>
 * <pre>
 *   [ciclo advanceQueue, cada 5s]
 *       IN_QUEUE → IN_PROGRESS (hasta kitchen.capacity tickets)
 *
 *   [ciclo completeInProgress, cada 10s]
 *       IN_PROGRESS → COMPLETED (si started_at ≤ ahora - preparation.minutes)
 *           └── escribe order.ready al outbox → order-service recibe → READY
 * </pre>
 *
 * <h2>Por qué dos ciclos independientes</h2>
 * Separar avance y completado permite ajustar independientemente:
 * - Frecuencia de pick-up de tickets de la cola
 * - Tiempo de preparación simulado ({@code kitchen.progression.preparation-minutes})
 *
 * <h2>Seguridad multi-instancia</h2>
 * Ambos métodos delegan a {@link TicketProgressionHelper} que usa
 * {@code FOR UPDATE SKIP LOCKED} → múltiples instancias del kitchen-service
 * procesan subconjuntos disjuntos sin colisiones.
 *
 * <h2>fixedDelay vs fixedRate</h2>
 * {@code fixedDelay} garantiza que el siguiente ciclo comienza DESPUÉS de que
 * el anterior termina. Con {@code fixedRate}, si el proceso tarda más del intervalo,
 * los ciclos se acumulan y compiten por los mismos locks. {@code fixedDelay} es
 * más seguro para operaciones DB con SKIP LOCKED.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TicketProgressionScheduler {

    private final TicketProgressionHelper progressionHelper;
    private final KitchenMetricsService   metrics;

    /**
     * Capacidad máxima de la cocina: cuántos tickets pueden pasar a IN_PROGRESS
     * simultáneamente por cada instancia del servicio.
     */
    @Value("${kitchen.progression.capacity:5}")
    private int kitchenCapacity;

    /**
     * Tiempo en minutos que un ticket pasa en IN_PROGRESS antes de ser completado
     * automáticamente. Simula el tiempo de preparación de los platos.
     */
    @Value("${kitchen.progression.preparation-minutes:2}")
    private int preparationMinutes;

    /**
     * Avanza tickets de IN_QUEUE a IN_PROGRESS respetando la capacidad de cocina.
     * Se ejecuta cada 5 segundos con fixedDelay para evitar solapamientos.
     */
    @Scheduled(fixedDelayString = "${kitchen.progression.advance-delay-ms:5000}")
    public void advanceQueue() {
        try {
            int advanced = progressionHelper.advanceInQueueBatch(kitchenCapacity);

            if (advanced > 0) {
                log.info("progression.advanceQueue: {} tickets IN_QUEUE→IN_PROGRESS", advanced);
            }

            // Actualizar gauges
            metrics.setTicketsInQueueCount(progressionHelper.countByStatus("IN_QUEUE"));
            metrics.setTicketsInProgressCount(progressionHelper.countByStatus("IN_PROGRESS"));

        } catch (Exception e) {
            log.error("progression.advanceQueue: error inesperado — continuará en el próximo ciclo", e);
        }
    }

    /**
     * Completa tickets IN_PROGRESS que han superado el tiempo de preparación.
     * Se ejecuta cada 10 segundos con fixedDelay.
     */
    @Scheduled(fixedDelayString = "${kitchen.progression.complete-delay-ms:10000}")
    public void completeReady() {
        try {
            Duration preparationTime = Duration.ofMinutes(preparationMinutes);
            int completed = progressionHelper.completeReadyBatch(kitchenCapacity * 2, preparationTime);

            if (completed > 0) {
                log.info("progression.completeReady: {} tickets IN_PROGRESS→COMPLETED (order.ready emitido)",
                        completed);
            }

            // Actualizar gauges tras completar
            metrics.setTicketsInProgressCount(progressionHelper.countByStatus("IN_PROGRESS"));

        } catch (Exception e) {
            log.error("progression.completeReady: error inesperado — continuará en el próximo ciclo", e);
        }
    }
}
