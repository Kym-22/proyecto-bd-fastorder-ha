package com.fastorder.kitchen.application.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fastorder.kitchen.application.event.OrderConfirmedEvent;
import com.fastorder.kitchen.domain.exception.KitchenTicketNotFoundException;
import com.fastorder.kitchen.domain.exception.RetryableKitchenException;
import com.fastorder.kitchen.domain.model.KitchenTicket;
import com.fastorder.kitchen.domain.model.OutboxEvent;
import com.fastorder.kitchen.domain.model.TicketItem;
import com.fastorder.kitchen.domain.model.TicketStatus;
import com.fastorder.kitchen.domain.repository.KitchenTicketRepository;
import com.fastorder.kitchen.domain.repository.OutboxEventRepository;
import com.fastorder.kitchen.infrastructure.messaging.RabbitMQConstants;
import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Servicio transaccional de la Saga para kitchen-service.
 *
 * <h2>Por qué existe separado del consumer</h2>
 * Spring implementa {@code @Transactional} vía proxy AOP. Si el consumer
 * llamase a sus propios métodos {@code @Transactional} (self-invocation),
 * el proxy no interceptaría. Al tener este servicio separado, el consumer
 * llama a través del proxy → transacciones correctamente demarcadas.
 *
 * <h2>Idempotencia de dos capas</h2>
 * <pre>
 *   Capa 1 — pre-check (fuera de TX, O(1)):
 *       existsByOrderId() → si ya existe → skip inmediato
 *
 *   Capa 2 — dentro de TX (TOCTOU):
 *       re-check con REPEATABLE_READ → si otra réplica insertó entre el
 *       pre-check y el inicio de la TX → detectamos el duplicado
 *
 *   Backstop — UNIQUE constraint (order_id):
 *       si dos réplicas pasan ambas capas simultáneamente, solo una puede
 *       hacer COMMIT. La otra recibe DataIntegrityViolationException →
 *       el consumer lo captura como ALREADY_PROCESSED.
 * </pre>
 *
 * <h2>Boundary de transacción</h2>
 * <pre>
 *   Consumer.onMessage()   [sin TX]
 *       ├── existsByOrderId()          → TX corta readOnly READ_COMMITTED
 *       └── createTicketIfNotExists()  → TX REPEATABLE_READ
 *               ├── re-check
 *               ├── INSERT ticket + items (cascade)
 *               └── INSERT outbox KITCHEN_TICKET_CREATED
 * </pre>
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class KitchenTicketSagaService {

    private final KitchenTicketRepository ticketRepository;
    private final OutboxEventRepository   outboxEventRepository;
    private final KitchenMetricsService   metrics;
    private final ObjectMapper            objectMapper;

    // ─── Resultado de procesamiento ───────────────────────────────────────────

    public enum ProcessingResult { SUCCESS, ALREADY_PROCESSED }

    // ─── Pre-check (sin TX pesada) ────────────────────────────────────────────

    /**
     * Verifica si ya existe un ticket para el orderId.
     * Usada como pre-check rápido por el consumer, fuera de la TX principal.
     *
     * @return {@code true} si ya existe (el mensaje es un duplicado → skip)
     */
    @Transactional(readOnly = true, isolation = Isolation.READ_COMMITTED,
                   propagation = Propagation.SUPPORTS)
    public boolean ticketExistsForOrder(UUID orderId) {
        return ticketRepository.existsByOrderId(orderId);
    }

    // ─── Creación de ticket (idempotente) ─────────────────────────────────────

    /**
     * Crea un KitchenTicket a partir de {@code order.confirmed}:
     * <ol>
     *   <li>Re-check de idempotencia dentro de TX (TOCTOU)</li>
     *   <li>Crea {@link KitchenTicket} + {@link TicketItem}s en cascade</li>
     *   <li>Escribe {@code KITCHEN_TICKET_CREATED} al outbox en la MISMA TX</li>
     * </ol>
     *
     * <p>Si el INSERT viola el UNIQUE constraint (order_id), Hibernate lanza
     * {@code DataIntegrityViolationException} → el consumer lo captura y hace ACK.
     *
     * @throws RetryableKitchenException si falla la serialización JSON del payload
     */
    @Transactional(isolation = Isolation.REPEATABLE_READ,
                   rollbackFor = Exception.class, timeout = 10)
    public ProcessingResult createTicketIfNotExists(OrderConfirmedEvent event) {
        UUID orderId = event.getOrderId();

        // Re-check TOCTOU dentro de TX con snapshot REPEATABLE_READ
        if (ticketRepository.existsByOrderId(orderId)) {
            log.debug("createTicket: orderId={} ya tiene ticket — ALREADY_PROCESSED", orderId);
            return ProcessingResult.ALREADY_PROCESSED;
        }

        // Construir ticket
        KitchenTicket ticket = KitchenTicket.builder()
                .orderId(orderId)
                .customerId(event.getCustomerId())
                .status(TicketStatus.IN_QUEUE)
                .correlationId(event.getCorrelationId())
                .priority(5)
                .notes(event.getNotes())
                .version(0L)
                .build();

        // Construir items (cascade ALL los persiste junto con el ticket)
        if (event.getItems() != null) {
            List<TicketItem> items = event.getItems().stream()
                    .map(dto -> TicketItem.builder()
                            .ticket(ticket)
                            .menuItemId(dto.getMenuItemId())
                            .menuItemName(dto.getMenuItemName())
                            .quantity(dto.getQuantity())
                            .build())
                    .collect(Collectors.toList());
            ticket.setItems(items);
        }

        ticketRepository.save(ticket);

        // Outbox KITCHEN_TICKET_CREATED en la MISMA TX → atomicidad garantizada
        writeOutboxEvent(ticket.getId(), "KITCHEN_TICKET", "KITCHEN_TICKET_CREATED",
                RabbitMQConstants.RK_KITCHEN_TICKET_CREATED,
                buildTicketCreatedPayload(ticket, event.getCorrelationId()));

        metrics.incrementTicketsCreated();
        log.info("kitchen.ticket.created: ticketId={} orderId={} items={}",
                ticket.getId(), orderId,
                ticket.getItems().size());

        return ProcessingResult.SUCCESS;
    }

    // ─── Transición IN_QUEUE → IN_PROGRESS ───────────────────────────────────

    /**
     * Transiciona un ticket de IN_QUEUE a IN_PROGRESS.
     * Llamado por {@code TicketProgressionHelper} dentro de su TX (PROPAGATION.REQUIRED).
     *
     * @throws KitchenTicketNotFoundException si el ticketId no existe
     * @throws IllegalStateException si la transición es inválida
     */
    @Transactional(rollbackFor = Exception.class, timeout = 10)
    public void startPreparation(UUID ticketId) {
        KitchenTicket ticket = loadTicket(ticketId);

        ticket.transitionTo(TicketStatus.IN_PROGRESS);
        ticket.setStartedAt(OffsetDateTime.now());
        ticketRepository.save(ticket);

        metrics.incrementTicketsStarted();
        log.info("kitchen.ticket.started: ticketId={} orderId={}", ticketId, ticket.getOrderId());
    }

    // ─── Transición IN_PROGRESS → COMPLETED + ORDER_READY outbox ─────────────

    /**
     * Completa un ticket de cocina:
     * <ol>
     *   <li>Transiciona IN_PROGRESS → COMPLETED</li>
     *   <li>Escribe {@code ORDER_READY} al outbox en la MISMA TX</li>
     * </ol>
     *
     * <p>Esto cierra el tramo kitchen-service de la Saga. El outbox relay publicará
     * {@code order.ready} para que order-service actualice el estado del pedido.
     *
     * @throws KitchenTicketNotFoundException si el ticketId no existe
     * @throws IllegalStateException si la transición es inválida
     */
    @Transactional(rollbackFor = Exception.class, timeout = 10)
    public void completeTicket(UUID ticketId) {
        KitchenTicket ticket = loadTicket(ticketId);

        ticket.transitionTo(TicketStatus.COMPLETED);
        ticket.setCompletedAt(OffsetDateTime.now());
        ticketRepository.save(ticket);

        // ORDER_READY outbox en la MISMA TX → atomicidad con el cambio de estado
        writeOutboxEvent(ticket.getId(), "KITCHEN_TICKET", "ORDER_READY",
                RabbitMQConstants.RK_ORDER_READY,
                buildOrderReadyPayload(ticket));

        metrics.incrementTicketsCompleted();
        log.info("order.ready: ticketId={} orderId={} — Saga completada en kitchen-service",
                ticketId, ticket.getOrderId());
    }

    // ─── Rechazo de ticket ────────────────────────────────────────────────────

    /**
     * Rechaza un ticket por la cocina.
     * Escribe {@code KITCHEN_REJECTED} al outbox para notificación al cliente.
     *
     * @throws KitchenTicketNotFoundException si el ticketId no existe
     * @throws IllegalStateException si la transición es inválida (terminal)
     */
    @Transactional(rollbackFor = Exception.class, timeout = 10)
    public void rejectTicket(UUID ticketId, String reason) {
        KitchenTicket ticket = loadTicket(ticketId);

        ticket.transitionTo(TicketStatus.REJECTED);
        ticketRepository.save(ticket);

        writeOutboxEvent(ticket.getId(), "KITCHEN_TICKET", "KITCHEN_REJECTED",
                RabbitMQConstants.RK_KITCHEN_REJECTED,
                buildRejectedPayload(ticket, reason));

        metrics.incrementTicketsRejected();
        log.warn("kitchen.rejected: ticketId={} orderId={} razón='{}'",
                ticketId, ticket.getOrderId(), reason);
    }

    // ─── Helpers privados ─────────────────────────────────────────────────────

    private KitchenTicket loadTicket(UUID ticketId) {
        return ticketRepository.findById(ticketId)
                .orElseThrow(() -> new KitchenTicketNotFoundException(ticketId));
    }

    private void writeOutboxEvent(UUID aggregateId, String aggregateType,
                                   String eventType, String routingKey,
                                   Object payload) {
        String payloadJson;
        try {
            payloadJson = objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new RetryableKitchenException(
                    "Error serializando outbox event " + eventType + " para aggregateId=" + aggregateId, e);
        }

        outboxEventRepository.save(OutboxEvent.builder()
                .aggregateType(aggregateType)
                .aggregateId(aggregateId)
                .eventType(eventType)
                .routingKey(routingKey)
                .payload(payloadJson)
                .status("PENDING")
                .retryCount(0)
                .build());
    }

    // ─── Builders de payload ──────────────────────────────────────────────────

    /**
     * Payload de {@code kitchen.ticket.created}.
     * order-service lo consume en KitchenTicketConsumer para transicionar
     * CONFIRMED → IN_PREPARATION y guardar el ticketId en el pedido.
     */
    private Map<String, Object> buildTicketCreatedPayload(KitchenTicket ticket, String correlationId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId",       UUID.randomUUID().toString());
        payload.put("orderId",       ticket.getOrderId().toString());
        payload.put("ticketId",      ticket.getId().toString());
        if (ticket.getCustomerId() != null) {
            payload.put("customerId", ticket.getCustomerId().toString());
        }
        payload.put("correlationId", correlationId);
        payload.put("occurredAt",    OffsetDateTime.now().toString());
        return payload;
    }

    /**
     * Payload de {@code order.ready}.
     * order-service lo consume en OrderReadyConsumer para transicionar
     * IN_PREPARATION → READY (Saga completada).
     */
    private Map<String, Object> buildOrderReadyPayload(KitchenTicket ticket) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId",       UUID.randomUUID().toString());
        payload.put("orderId",       ticket.getOrderId().toString());
        payload.put("ticketId",      ticket.getId().toString());
        if (ticket.getCustomerId() != null) {
            payload.put("customerId", ticket.getCustomerId().toString());
        }
        payload.put("correlationId", ticket.getCorrelationId());
        payload.put("occurredAt",    OffsetDateTime.now().toString());
        return payload;
    }

    /** Payload de {@code kitchen.rejected} — para notification-service. */
    private Map<String, Object> buildRejectedPayload(KitchenTicket ticket, String reason) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId",       UUID.randomUUID().toString());
        payload.put("orderId",       ticket.getOrderId().toString());
        payload.put("ticketId",      ticket.getId().toString());
        if (ticket.getCustomerId() != null) {
            payload.put("customerId", ticket.getCustomerId().toString());
        }
        payload.put("reason",        reason);
        payload.put("correlationId", ticket.getCorrelationId());
        payload.put("occurredAt",    OffsetDateTime.now().toString());
        return payload;
    }
}
