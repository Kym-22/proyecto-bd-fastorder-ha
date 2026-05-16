package com.fastorder.kitchen.infrastructure.scheduling;

import com.fastorder.kitchen.domain.model.KitchenTicket;
import com.fastorder.kitchen.domain.model.TicketStatus;
import com.fastorder.kitchen.domain.repository.KitchenTicketRepository;
import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import com.fastorder.kitchen.application.service.KitchenTicketSagaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;

/**
 * Helper transaccional para el TicketProgressionScheduler.
 *
 * <h2>Por qué existe esta clase</h2>
 * El scheduler necesita:
 * <ol>
 *   <li>Adquirir un lock exclusivo en los tickets a procesar ({@code FOR UPDATE SKIP LOCKED})</li>
 *   <li>Transicionar su estado (IN_QUEUE→IN_PROGRESS o IN_PROGRESS→COMPLETED)</li>
 *   <li>Para COMPLETED: escribir {@code order.ready} al outbox en la MISMA TX</li>
 * </ol>
 *
 * <p>Separar esta lógica del scheduler evita el problema de self-invocation con
 * {@code @Transactional}. El scheduler llama a estos métodos a través del proxy AOP.
 *
 * <h2>Seguridad multi-instancia</h2>
 * <pre>
 *   Pod A: SELECT IN_QUEUE FOR UPDATE SKIP LOCKED → obtiene tickets 1, 2, 3
 *   Pod B: SELECT IN_QUEUE FOR UPDATE SKIP LOCKED → las filas 1,2,3 están bloqueadas
 *           → obtiene tickets 4, 5, 6 (disjuntos)
 *   →  Sin duplicados, sin pérdidas, procesamiento paralelo seguro
 * </pre>
 *
 * <h2>Delegación a KitchenTicketSagaService</h2>
 * Las transiciones de estado y escritura de outbox se delegan a
 * {@link KitchenTicketSagaService}. Como ambos métodos usan {@code PROPAGATION.REQUIRED},
 * se unen a la TX abierta por este helper — el lock SKIP LOCKED permanece activo
 * durante toda la operación.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TicketProgressionHelper {

    private final KitchenTicketRepository  ticketRepository;
    private final KitchenTicketSagaService sagaService;
    private final KitchenMetricsService    metrics;

    /**
     * Avanza tickets IN_QUEUE → IN_PROGRESS hasta {@code capacity} tickets.
     *
     * <p>Respeta la prioridad (DESC) y el orden de llegada (ASC) para procesamiento FIFO
     * dentro de cada nivel de prioridad.
     *
     * @param capacity máximo de tickets a avanzar en este ciclo
     * @return número de tickets avanzados
     */
    @Transactional(timeout = 15)
    public int advanceInQueueBatch(int capacity) {
        List<KitchenTicket> tickets = ticketRepository.findInQueueForUpdateSkipLocked(capacity);

        if (tickets.isEmpty()) {
            return 0;
        }

        int advanced = 0;
        for (KitchenTicket ticket : tickets) {
            try {
                sagaService.startPreparation(ticket.getId());
                advanced++;
                log.debug("progression: ticketId={} orderId={} IN_QUEUE→IN_PROGRESS",
                        ticket.getId(), ticket.getOrderId());
            } catch (IllegalStateException e) {
                // Ticket ya no está en IN_QUEUE (otro scheduler lo movió) → skip
                log.warn("progression.advanceInQueue: transición inválida para ticketId={} — {}",
                        ticket.getId(), e.getMessage());
            } catch (Exception e) {
                // Error inesperado → log y continúa con el siguiente
                log.error("progression.advanceInQueue: error para ticketId={}", ticket.getId(), e);
            }
        }

        return advanced;
    }

    /**
     * Completa tickets IN_PROGRESS que llevan más de {@code preparationTime} en preparación.
     *
     * <p>Para cada ticket completado, {@link KitchenTicketSagaService#completeTicket(java.util.UUID)}
     * escribe el evento {@code order.ready} al outbox dentro de la MISMA TX.
     *
     * @param limit           máximo de tickets a completar por ciclo
     * @param preparationTime tiempo mínimo en IN_PROGRESS antes de completar
     * @return número de tickets completados
     */
    @Transactional(timeout = 30)
    public int completeReadyBatch(int limit, Duration preparationTime) {
        OffsetDateTime threshold = OffsetDateTime.now().minus(preparationTime);
        List<KitchenTicket> tickets = ticketRepository.findInProgressReadyToComplete(limit, threshold);

        if (tickets.isEmpty()) {
            return 0;
        }

        int completed = 0;
        for (KitchenTicket ticket : tickets) {
            try {
                sagaService.completeTicket(ticket.getId());
                completed++;
                log.debug("progression: ticketId={} orderId={} IN_PROGRESS→COMPLETED + order.ready emitido",
                        ticket.getId(), ticket.getOrderId());
            } catch (IllegalStateException e) {
                log.warn("progression.completeReady: transición inválida para ticketId={} — {}",
                        ticket.getId(), e.getMessage());
            } catch (Exception e) {
                log.error("progression.completeReady: error para ticketId={}", ticket.getId(), e);
            }
        }

        return completed;
    }

    /** Cuenta tickets por estado para los gauges de Prometheus. */
    public long countByStatus(String status) {
        return ticketRepository.countByStatus(status);
    }
}
