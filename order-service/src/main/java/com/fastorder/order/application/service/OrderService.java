package com.fastorder.order.application.service;

import com.fastorder.order.application.dto.request.CreateOrderRequest;
import com.fastorder.order.application.dto.response.OrderResponse;
import com.fastorder.order.domain.model.*;
import com.fastorder.order.domain.repository.OrderRepository;
import com.fastorder.order.domain.repository.OutboxEventRepository;
import com.fastorder.order.infrastructure.messaging.RabbitMQConstants;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.persistence.EntityNotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional(readOnly = true)
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    /**
     * Crea un pedido con idempotencia.
     * Si ya existe una orden con ese idempotencyKey, retorna la existente.
     * Escribe el OutboxEvent en la misma transacción → garantía de consistencia.
     */
    @Transactional
    public OrderResponse createOrder(String idempotencyKey, CreateOrderRequest request) {
        // 1. Verificar idempotencia — si el pedido ya fue creado, retornar el mismo
        return orderRepository.findByIdempotencyKey(idempotencyKey)
                .map(existingOrder -> {
                    log.info("Pedido duplicado detectado — retornando existente: orderId={}, idempotencyKey={}",
                            existingOrder.getId(), idempotencyKey);
                    return toResponse(existingOrder);
                })
                .orElseGet(() -> createNewOrder(idempotencyKey, request));
    }

    private OrderResponse createNewOrder(String idempotencyKey, CreateOrderRequest request) {
        // 2. Calcular total
        BigDecimal total = request.getItems().stream()
                .map(item -> item.getUnitPrice().multiply(BigDecimal.valueOf(item.getQuantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        // 3. Construir la entidad Order
        Order order = Order.builder()
                .customerId(request.getCustomerId())
                .totalAmount(total)
                .notes(request.getNotes())
                .idempotencyKey(idempotencyKey)
                .build();

        // 4. Agregar items
        request.getItems().forEach(itemReq -> {
            OrderItem item = OrderItem.builder()
                    .order(order)
                    .menuItemId(itemReq.getMenuItemId())
                    .menuItemName(itemReq.getMenuItemName())
                    .quantity(itemReq.getQuantity())
                    .unitPrice(itemReq.getUnitPrice())
                    .build();
            order.getItems().add(item);
        });

        // 5. Persistir orden
        Order saved = orderRepository.saveAndFlush(order);

        // 6. Escribir OutboxEvent en la MISMA transacción
        // Esto garantiza que si el broker cae, el relay retoma el evento al reiniciar
        writeOutboxEvent(saved);

        log.info("Pedido creado: orderId={}, customerId={}, total={}, items={}",
                saved.getId(), saved.getCustomerId(), saved.getTotalAmount(), saved.getItems().size());

        return toResponse(saved);
    }

    public OrderResponse findById(UUID orderId) {
        Order order = orderRepository.findByIdWithItems(orderId)
                .orElseThrow(() -> new EntityNotFoundException("Pedido no encontrado: " + orderId));
        return toResponse(order);
    }

    public List<OrderResponse> findByCustomer(UUID customerId) {
        return orderRepository.findByCustomerIdOrderByCreatedAtDesc(customerId).stream()
                .map(this::toResponse)
                .toList();
    }

    /**
     * Actualiza el estado del pedido — invocado por los consumers de RabbitMQ.
     */
    @Transactional
    public void updateStatus(UUID orderId, OrderStatus newStatus) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new EntityNotFoundException("Pedido no encontrado: " + orderId));

        order.transitionTo(newStatus);
        orderRepository.save(order);

        log.info("Estado de pedido actualizado: orderId={}, newStatus={}", orderId, newStatus);
    }

    private void writeOutboxEvent(Order order) {
        try {
            String payload = objectMapper.writeValueAsString(Map.of(
                    "orderId",    order.getId().toString(),
                    "customerId", order.getCustomerId().toString(),
                    "totalAmount", order.getTotalAmount(),
                    "status",     order.getStatus().name(),
                    "items",      order.getItems().stream().map(i -> Map.of(
                            "menuItemId",   i.getMenuItemId().toString(),
                            "menuItemName", i.getMenuItemName(),
                            "quantity",     i.getQuantity(),
                            "unitPrice",    i.getUnitPrice()
                    )).toList()
            ));

            OutboxEvent event = OutboxEvent.builder()
                    .aggregateType("ORDER")
                    .aggregateId(order.getId())
                    .eventType("ORDER_CREATED")
                    .routingKey(RabbitMQConstants.RK_ORDER_CREATED)
                    .payload(payload)
                    .build();

            outboxEventRepository.save(event);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error serializando OutboxEvent para orderId=" + order.getId(), e);
        }
    }

    private OrderResponse toResponse(Order o) {
        List<OrderResponse.OrderItemResponse> itemResponses = o.getItems().stream()
                .map(i -> OrderResponse.OrderItemResponse.builder()
                        .id(i.getId())
                        .menuItemId(i.getMenuItemId())
                        .menuItemName(i.getMenuItemName())
                        .quantity(i.getQuantity())
                        .unitPrice(i.getUnitPrice())
                        .subtotal(i.getUnitPrice().multiply(BigDecimal.valueOf(i.getQuantity())))
                        .build())
                .toList();

        return OrderResponse.builder()
                .id(o.getId())
                .customerId(o.getCustomerId())
                .status(o.getStatus())
                .totalAmount(o.getTotalAmount())
                .currency(o.getCurrency())
                .notes(o.getNotes())
                .items(itemResponses)
                .createdAt(o.getCreatedAt())
                .updatedAt(o.getUpdatedAt())
                .build();
    }
}
