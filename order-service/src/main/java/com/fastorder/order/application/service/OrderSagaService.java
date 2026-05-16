package com.fastorder.order.application.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fastorder.order.application.event.KitchenTicketCreatedEvent;
import com.fastorder.order.application.event.OrderReadyEvent;
import com.fastorder.order.application.event.StockInsufficientEvent;
import com.fastorder.order.application.event.StockReservedEvent;
import com.fastorder.order.domain.exception.OrderNotFoundException;
import com.fastorder.order.domain.exception.RetryableOrderException;
import com.fastorder.order.domain.model.Order;
import com.fastorder.order.domain.model.OrderStatus;
import com.fastorder.order.domain.model.OutboxEvent;
import com.fastorder.order.domain.repository.OrderRepository;
import com.fastorder.order.domain.repository.OutboxEventRepository;
import com.fastorder.order.infrastructure.messaging.RabbitMQConstants;
import com.fastorder.order.infrastructure.metrics.OrderMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Servicio transaccional de la Saga del order-service.
 *
 * <h2>Por qué esta clase existe separada de los consumers</h2>
 * Spring implementa {@code @Transactional} vía proxy AOP. Si un consumer llama
 * a sus propios métodos {@code @Transactional}, el proxy no intercepta (self-invocation)
 * y la anotación es ignorada. Al tener esta clase separada, los consumers la
 * inyectan y llaman a través del proxy de Spring → las transacciones abren y
 * cierran correctamente.
 *
 * <h2>Patrón de idempotencia de dos capas</h2>
 * <pre>
 *   Capa 1 — Pre-check (fuera de TX, O(1)):
 *     getOrderStatus(orderId) → si ya está en estado objetivo → skip inmediato
 *
 *   Capa 2 — Dentro de TX (protección TOCTOU):
 *     Si entre el pre-check y el inicio de la TX otra réplica procesó el mismo
 *     mensaje, re-check con REPEATABLE_READ garantiza que vemos el estado final.
 *
 *   Backstop — @Version Optimistic Lock:
 *     Si dos réplicas pasan el pre-check simultáneamente, solo una puede commitear.
 *     La otra recibe OptimisticLockingFailureException → retryable → al reintentar
 *     ve el estado final y retorna ALREADY_PROCESSED.
 * </pre>
 *
 * <h2>Boundary de transacción</h2>
 * Las TX se abren lo más tarde posible y se cierran lo antes posible:
 * <pre>
 *   Consumer.onMessage()   [sin TX]
 *       ├── getOrderStatus()  → TX corta readOnly READ_COMMITTED
 *       └── handle*()         → TX REPEATABLE_READ (carga Order + escribe Outbox) → COMMIT
 * </pre>
 * Con REPEATABLE_READ, el snapshot dentro de la TX es consistente: si leemos
 * {@code order.status = PENDING} al inicio, sabemos que nadie más lo modificó
 * durante la TX (el OL lo confirma al hacer COMMIT).
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderSagaService {

    private final OrderRepository      orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final OrderMetricsService  metrics;
    private final ObjectMapper         objectMapper;

    // ─── Resultado de procesamiento ───────────────────────────────────────────

    public enum ProcessingResult { SUCCESS, ALREADY_PROCESSED }

    // ─── Pre-check (sin TX pesada — solo lectura rápida) ─────────────────────

    /**
     * Obtiene el estado actual del pedido para el pre-check de idempotencia.
     *
     * <p>PROPAGATION.SUPPORTS: si ya hay una TX activa la usa; si no, lee sin TX.
     * READ_COMMITTED garantiza que vemos el último estado commiteado por cualquier réplica.
     *
     * @return estado actual, o {@code null} si el pedido no existe aún
     *         (se manejará dentro de la TX principal)
     */
    @Transactional(readOnly = true, isolation = Isolation.READ_COMMITTED,
                   propagation = Propagation.SUPPORTS)
    public OrderStatus getOrderStatus(UUID orderId) {
        return orderRepository.findById(orderId)
                .map(Order::getStatus)
                .orElse(null);
    }

    // ─── stock.reserved → PENDING → CONFIRMED ────────────────────────────────

    /**
     * Procesa el evento {@code stock.reserved}:
     * <ol>
     *   <li>Carga el pedido (con snapshot {@code @Version} para OL)</li>
     *   <li>Re-check de idempotencia dentro de la TX (TOCTOU)</li>
     *   <li>Transiciona PENDING → CONFIRMED</li>
     *   <li>Escribe {@code ORDER_CONFIRMED} al outbox en la misma TX (atomicidad)</li>
     * </ol>
     *
     * <p>El outbox event {@code order.confirmed} es necesario para que kitchen-service
     * cree el ticket de cocina.
     *
     * @throws OrderNotFoundException si el orderId no existe en DB (non-retryable)
     * @throws RetryableOrderException si hay conflicto de OL (retryable)
     */
    @Transactional(isolation = Isolation.REPEATABLE_READ,
                   rollbackFor = Exception.class, timeout = 10)
    public ProcessingResult handleStockReserved(StockReservedEvent event) {
        UUID orderId = event.getOrderId();
        Order order  = loadOrder(orderId);

        // Re-check dentro de TX (segunda capa de idempotencia)
        if (!OrderStatus.PENDING.equals(order.getStatus())) {
            log.debug("handleStockReserved: orderId={} ya en status={} — skip idempotente",
                    orderId, order.getStatus());
            return ProcessingResult.ALREADY_PROCESSED;
        }

        // Transición de estado — lanza IllegalStateException si no es válida
        order.transitionTo(OrderStatus.CONFIRMED);
        orderRepository.save(order);   // @Version → OL backstop

        // Outbox event en la MISMA TX → atomicidad garantizada
        writeOutboxEvent(order.getId(), "ORDER", "ORDER_CONFIRMED",
                RabbitMQConstants.RK_ORDER_CONFIRMED,
                buildOrderConfirmedPayload(order, event.getCorrelationId()));

        metrics.recordStateTransition(OrderStatus.PENDING, OrderStatus.CONFIRMED);
        log.info("order.confirmed: orderId={} PENDING→CONFIRMED", orderId);
        return ProcessingResult.SUCCESS;
    }

    // ─── stock.insufficient → PENDING → CANCELLED ────────────────────────────

    /**
     * Procesa el evento {@code stock.insufficient}:
     * <ol>
     *   <li>Transiciona PENDING → CANCELLED</li>
     *   <li>Escribe {@code ORDER_CANCELLED} al outbox</li>
     * </ol>
     *
     * <p>No se necesita compensación de inventario: inventory-service NO reservó
     * nada cuando detectó stock insuficiente.
     *
     * @throws OrderNotFoundException si el orderId no existe (non-retryable)
     */
    @Transactional(isolation = Isolation.REPEATABLE_READ,
                   rollbackFor = Exception.class, timeout = 10)
    public ProcessingResult handleStockInsufficient(StockInsufficientEvent event) {
        UUID orderId = event.getOrderId();
        Order order  = loadOrder(orderId);

        if (!OrderStatus.PENDING.equals(order.getStatus())) {
            log.debug("handleStockInsufficient: orderId={} ya en status={} — skip", orderId, order.getStatus());
            return ProcessingResult.ALREADY_PROCESSED;
        }

        order.transitionTo(OrderStatus.CANCELLED);
        orderRepository.save(order);

        String reason = buildInsufficientReason(event);
        writeOutboxEvent(order.getId(), "ORDER", "ORDER_CANCELLED",
                RabbitMQConstants.RK_ORDER_CANCELLED,
                buildOrderCancelledPayload(order, reason, event.getCorrelationId()));

        metrics.recordStateTransition(OrderStatus.PENDING, OrderStatus.CANCELLED);
        log.info("order.cancelled: orderId={} PENDING→CANCELLED razón='{}'", orderId, reason);
        return ProcessingResult.SUCCESS;
    }

    // ─── kitchen.ticket.created → CONFIRMED → IN_PREPARATION ─────────────────

    /**
     * Procesa el evento {@code kitchen.ticket.created}:
     * <ol>
     *   <li>Transiciona CONFIRMED → IN_PREPARATION</li>
     *   <li>Guarda el {@code ticketId} de kitchen-service en el pedido</li>
     * </ol>
     *
     * <p>No escribe evento al outbox: kitchen-service ya publicó {@code kitchen.ticket.created}.
     * notification-service lo captura vía wildcard.
     *
     * @throws OrderNotFoundException si el orderId no existe (non-retryable)
     */
    @Transactional(isolation = Isolation.REPEATABLE_READ,
                   rollbackFor = Exception.class, timeout = 10)
    public ProcessingResult handleKitchenTicketCreated(KitchenTicketCreatedEvent event) {
        UUID orderId = event.getOrderId();
        Order order  = loadOrder(orderId);

        if (!OrderStatus.CONFIRMED.equals(order.getStatus())) {
            log.debug("handleKitchenTicketCreated: orderId={} ya en status={} — skip", orderId, order.getStatus());
            return ProcessingResult.ALREADY_PROCESSED;
        }

        order.setKitchenTicketId(event.getTicketId());
        order.transitionTo(OrderStatus.IN_PREPARATION);
        orderRepository.save(order);

        metrics.recordStateTransition(OrderStatus.CONFIRMED, OrderStatus.IN_PREPARATION);
        log.info("kitchen.ticket: orderId={} CONFIRMED→IN_PREPARATION ticketId={}",
                orderId, event.getTicketId());
        return ProcessingResult.SUCCESS;
    }

    // ─── order.ready → IN_PREPARATION → READY ────────────────────────────────

    /**
     * Procesa el evento {@code order.ready}:
     * <ol>
     *   <li>Transiciona IN_PREPARATION → READY</li>
     * </ol>
     *
     * <p>No escribe evento al outbox: kitchen-service ya publicó {@code order.ready}.
     *
     * @throws OrderNotFoundException si el orderId no existe (non-retryable)
     */
    @Transactional(isolation = Isolation.REPEATABLE_READ,
                   rollbackFor = Exception.class, timeout = 10)
    public ProcessingResult handleOrderReady(OrderReadyEvent event) {
        UUID orderId = event.getOrderId();
        Order order  = loadOrder(orderId);

        if (!OrderStatus.IN_PREPARATION.equals(order.getStatus())) {
            log.debug("handleOrderReady: orderId={} ya en status={} — skip", orderId, order.getStatus());
            return ProcessingResult.ALREADY_PROCESSED;
        }

        order.transitionTo(OrderStatus.READY);
        orderRepository.save(order);

        metrics.recordStateTransition(OrderStatus.IN_PREPARATION, OrderStatus.READY);
        log.info("order.ready: orderId={} IN_PREPARATION→READY", orderId);
        return ProcessingResult.SUCCESS;
    }

    // ─── Helpers privados ─────────────────────────────────────────────────────

    /**
     * Carga un pedido por ID.
     * Lanza {@link OrderNotFoundException} si no existe — non-retryable: el consumer
     * debe hacer NACK directo hacia DLQ.
     */
    private Order loadOrder(UUID orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    /** Persiste un OutboxEvent en la TX actual. */
    private void writeOutboxEvent(UUID aggregateId, String aggregateType,
                                   String eventType, String routingKey,
                                   Object payload) {
        String payloadJson;
        try {
            payloadJson = objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new RetryableOrderException(
                    "Error serializando outbox event " + eventType + " para orderId=" + aggregateId, e);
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

    // ─── Builders de payload para el outbox ──────────────────────────────────

    /**
     * Payload de {@code order.confirmed} — kitchen-service lo usará para crear el ticket.
     * Incluye items con nombre y precio snapshot para que kitchen-service no necesite
     * consultar menu-service.
     */
    private Map<String, Object> buildOrderConfirmedPayload(Order order, String correlationId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId",       UUID.randomUUID().toString());
        payload.put("orderId",       order.getId().toString());
        payload.put("customerId",    order.getCustomerId().toString());
        payload.put("totalAmount",   order.getTotalAmount());
        payload.put("currency",      order.getCurrency());
        payload.put("notes",         order.getNotes());
        payload.put("correlationId", correlationId);
        payload.put("occurredAt",    OffsetDateTime.now().toString());
        payload.put("items", order.getItems().stream()
                .map(i -> {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("menuItemId",   i.getMenuItemId().toString());
                    item.put("menuItemName", i.getMenuItemName());
                    item.put("quantity",     i.getQuantity());
                    item.put("unitPrice",    i.getUnitPrice());
                    return item;
                }).toList());
        return payload;
    }

    /**
     * Payload de {@code order.cancelled} — incluye razón legible para notificación al cliente.
     */
    private Map<String, Object> buildOrderCancelledPayload(Order order, String reason,
                                                            String correlationId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId",       UUID.randomUUID().toString());
        payload.put("orderId",       order.getId().toString());
        payload.put("customerId",    order.getCustomerId().toString());
        payload.put("reason",        reason);
        payload.put("correlationId", correlationId);
        payload.put("occurredAt",    OffsetDateTime.now().toString());
        return payload;
    }

    /** Construye una razón legible a partir del evento de stock insuficiente. */
    private String buildInsufficientReason(StockInsufficientEvent event) {
        if (event.getInsufficientItems() == null || event.getInsufficientItems().isEmpty()) {
            return "Stock insuficiente";
        }
        return event.getInsufficientItems().stream()
                .map(d -> String.format("%s (requerido=%d, disponible=%d)",
                        d.getMenuItemName() != null ? d.getMenuItemName() : d.getMenuItemId(),
                        d.getQuantityRequired(),
                        d.getQuantityAvailable()))
                .reduce((a, b) -> a + "; " + b)
                .orElse("Stock insuficiente");
    }
}
