package com.fastorder.kitchen.application.service;

import com.fastorder.kitchen.application.dto.response.KitchenTicketResponse;
import com.fastorder.kitchen.domain.exception.KitchenTicketNotFoundException;
import com.fastorder.kitchen.domain.model.KitchenTicket;
import com.fastorder.kitchen.domain.model.TicketStatus;
import com.fastorder.kitchen.domain.repository.KitchenTicketRepository;
import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

/**
 * Servicio principal del kitchen-service — operaciones REST y acciones manuales del staff.
 *
 * <h2>Separación de responsabilidades</h2>
 * <ul>
 *   <li>{@link KitchenService} — REST API + acciones manuales (markInProgress, markCompleted vía API)</li>
 *   <li>{@link KitchenTicketSagaService} — operaciones transaccionales del consumer y scheduler</li>
 * </ul>
 *
 * <p>Las acciones manuales del staff ({@code markInProgress}, {@code markCompleted},
 * {@code rejectTicket}) delegan la lógica de dominio y el outbox a
 * {@link KitchenTicketSagaService} para garantizar atomicidad y evitar duplicar código.
 */
@Service
@RequiredArgsConstructor
@Slf4j
@Transactional(readOnly = true)
public class KitchenService {

    private final KitchenTicketRepository  kitchenTicketRepository;
    private final KitchenTicketSagaService sagaService;
    private final KitchenMetricsService    metrics;

    // ─── Queries (readOnly) ───────────────────────────────────────────────────

    public List<KitchenTicketResponse> findQueue() {
        return kitchenTicketRepository.findInQueueOrderedByPriority().stream()
                .map(this::toResponse).toList();
    }

    public List<KitchenTicketResponse> findInProgress() {
        return kitchenTicketRepository.findInProgress().stream()
                .map(this::toResponse).toList();
    }

    public KitchenTicketResponse findByOrderId(UUID orderId) {
        return kitchenTicketRepository.findByOrderId(orderId)
                .map(this::toResponse)
                .orElseThrow(() -> new KitchenTicketNotFoundException(
                        "Ticket no encontrado para orderId: " + orderId));
    }

    public KitchenTicketResponse findById(UUID ticketId) {
        return kitchenTicketRepository.findById(ticketId)
                .map(this::toResponse)
                .orElseThrow(() -> new KitchenTicketNotFoundException(ticketId));
    }

    // ─── Acciones manuales del staff ──────────────────────────────────────────

    /**
     * El staff marca manualmente un ticket como iniciado (IN_QUEUE → IN_PROGRESS).
     * Delegado a {@link KitchenTicketSagaService#startPreparation(UUID)} para
     * garantizar la misma lógica que usa el scheduler automático.
     */
    @Transactional
    public KitchenTicketResponse markInProgress(UUID ticketId) {
        sagaService.startPreparation(ticketId);

        return kitchenTicketRepository.findById(ticketId)
                .map(this::toResponse)
                .orElseThrow(() -> new KitchenTicketNotFoundException(ticketId));
    }

    /**
     * El staff marca manualmente un ticket como completado (IN_PROGRESS → COMPLETED).
     *
     * <p>Delegado a {@link KitchenTicketSagaService#completeTicket(UUID)} que
     * transiciona el estado Y escribe {@code order.ready} al outbox en la MISMA TX.
     * El outbox relay publicará el evento a RabbitMQ para cerrar la Saga.
     */
    @Transactional
    public KitchenTicketResponse markCompleted(UUID ticketId) {
        sagaService.completeTicket(ticketId);

        return kitchenTicketRepository.findById(ticketId)
                .map(this::toResponse)
                .orElseThrow(() -> new KitchenTicketNotFoundException(ticketId));
    }

    /**
     * El staff rechaza un ticket (IN_QUEUE|IN_PROGRESS → REJECTED).
     *
     * <p>Delegado a {@link KitchenTicketSagaService#rejectTicket(UUID, String)} que
     * escribe {@code kitchen.rejected} al outbox para notificación al cliente.
     */
    @Transactional
    public KitchenTicketResponse rejectTicket(UUID ticketId, String reason) {
        sagaService.rejectTicket(ticketId, reason);

        return kitchenTicketRepository.findById(ticketId)
                .map(this::toResponse)
                .orElseThrow(() -> new KitchenTicketNotFoundException(ticketId));
    }

    // ─── Mapper privado ───────────────────────────────────────────────────────

    private KitchenTicketResponse toResponse(KitchenTicket t) {
        List<KitchenTicketResponse.TicketItemResponse> items = t.getItems().stream()
                .map(i -> KitchenTicketResponse.TicketItemResponse.builder()
                        .menuItemId(i.getMenuItemId())
                        .menuItemName(i.getMenuItemName())
                        .quantity(i.getQuantity())
                        .notes(i.getNotes())
                        .build())
                .toList();

        return KitchenTicketResponse.builder()
                .id(t.getId())
                .orderId(t.getOrderId())
                .customerId(t.getCustomerId())
                .status(t.getStatus().name())
                .priority(t.getPriority())
                .notes(t.getNotes())
                .items(items)
                .createdAt(t.getCreatedAt())
                .startedAt(t.getStartedAt())
                .completedAt(t.getCompletedAt())
                .build();
    }
}
