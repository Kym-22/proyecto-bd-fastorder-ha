package com.fastorder.order.application.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fastorder.order.application.event.KitchenTicketCreatedEvent;
import com.fastorder.order.application.event.OrderReadyEvent;
import com.fastorder.order.application.event.StockInsufficientEvent;
import com.fastorder.order.application.event.StockReservedEvent;
import com.fastorder.order.application.service.OrderSagaService.ProcessingResult;
import com.fastorder.order.domain.exception.OrderNotFoundException;
import com.fastorder.order.domain.model.Order;
import com.fastorder.order.domain.model.OrderStatus;
import com.fastorder.order.domain.model.OutboxEvent;
import com.fastorder.order.domain.repository.OrderRepository;
import com.fastorder.order.domain.repository.OutboxEventRepository;
import com.fastorder.order.infrastructure.metrics.OrderMetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("OrderSagaService — lógica de handlers de la Saga")
class OrderSagaServiceTest {

    @Mock  private OrderRepository       orderRepository;
    @Mock  private OutboxEventRepository outboxEventRepository;
    @Spy   private OrderMetricsService   metrics = new OrderMetricsService(new SimpleMeterRegistry());
    @Spy   private ObjectMapper          objectMapper = new ObjectMapper()
                                                            .registerModule(new JavaTimeModule());

    @InjectMocks
    private OrderSagaService sagaService;

    private UUID    orderId;
    private UUID    customerId;
    private Order   pendingOrder;

    @BeforeEach
    void setUp() {
        orderId    = UUID.randomUUID();
        customerId = UUID.randomUUID();
        pendingOrder = buildOrder(orderId, OrderStatus.PENDING);
    }

    // ─── handleStockReserved ──────────────────────────────────────────────────

    @Test
    @DisplayName("handleStockReserved: PENDING→CONFIRMED escribe outbox ORDER_CONFIRMED")
    void handleStockReserved_pendingOrder_transitionsAndWritesOutbox() {
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(pendingOrder));
        when(outboxEventRepository.existsByAggregateIdAndEventType(orderId, "ORDER_CONFIRMED"))
                .thenReturn(false);
        when(outboxEventRepository.save(any())).thenReturn(null);
        when(orderRepository.save(any())).thenReturn(pendingOrder);

        StockReservedEvent event = StockReservedEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(orderId)
                .correlationId("corr-123")
                .occurredAt(OffsetDateTime.now())
                .build();

        ProcessingResult result = sagaService.handleStockReserved(event);

        assertThat(result).isEqualTo(ProcessingResult.SUCCESS);
        assertThat(pendingOrder.getStatus()).isEqualTo(OrderStatus.CONFIRMED);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());

        OutboxEvent savedOutbox = outboxCaptor.getValue();
        assertThat(savedOutbox.getEventType()).isEqualTo("ORDER_CONFIRMED");
        assertThat(savedOutbox.getAggregateId()).isEqualTo(orderId);
        assertThat(savedOutbox.getStatus()).isEqualTo("PENDING");
        assertThat(savedOutbox.getPayload()).contains("orderId");
    }

    @Test
    @DisplayName("handleStockReserved: orden ya CONFIRMED + outbox escrito → ALREADY_PROCESSED")
    void handleStockReserved_alreadyConfirmed_withOutbox_returnsAlreadyProcessed() {
        Order confirmedOrder = buildOrder(orderId, OrderStatus.CONFIRMED);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(confirmedOrder));
        when(outboxEventRepository.existsByAggregateIdAndEventType(orderId, "ORDER_CONFIRMED"))
                .thenReturn(true);

        StockReservedEvent event = StockReservedEvent.builder()
                .orderId(orderId).correlationId("corr-123").build();

        ProcessingResult result = sagaService.handleStockReserved(event);

        assertThat(result).isEqualTo(ProcessingResult.ALREADY_PROCESSED);
        verify(orderRepository, never()).save(any());
        verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
    }

    @Test
    @DisplayName("handleStockReserved: orden no encontrada → OrderNotFoundException")
    void handleStockReserved_orderNotFound_throwsOrderNotFoundException() {
        when(orderRepository.findById(orderId)).thenReturn(Optional.empty());

        StockReservedEvent event = StockReservedEvent.builder().orderId(orderId).build();

        assertThatThrownBy(() -> sagaService.handleStockReserved(event))
                .isInstanceOf(OrderNotFoundException.class)
                .hasMessageContaining(orderId.toString());
    }

    // ─── handleStockInsufficient ──────────────────────────────────────────────

    @Test
    @DisplayName("handleStockInsufficient: PENDING→CANCELLED escribe outbox ORDER_CANCELLED")
    void handleStockInsufficient_pendingOrder_cancelsAndWritesOutbox() {
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(pendingOrder));
        when(orderRepository.save(any())).thenReturn(pendingOrder);
        when(outboxEventRepository.save(any())).thenReturn(null);

        StockInsufficientEvent event = StockInsufficientEvent.builder()
                .orderId(orderId)
                .correlationId("corr-456")
                .insufficientItems(List.of(
                        StockInsufficientEvent.InsufficientDetail.builder()
                                .menuItemId(UUID.randomUUID())
                                .menuItemName("Hamburguesa")
                                .quantityRequired(2)
                                .quantityAvailable(1)
                                .build()))
                .build();

        ProcessingResult result = sagaService.handleStockInsufficient(event);

        assertThat(result).isEqualTo(ProcessingResult.SUCCESS);
        assertThat(pendingOrder.getStatus()).isEqualTo(OrderStatus.CANCELLED);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("ORDER_CANCELLED");
        assertThat(outboxCaptor.getValue().getPayload()).contains("Hamburguesa");
    }

    @Test
    @DisplayName("handleStockInsufficient: orden ya CANCELLED → ALREADY_PROCESSED")
    void handleStockInsufficient_alreadyCancelled_returnsAlreadyProcessed() {
        Order cancelledOrder = buildOrder(orderId, OrderStatus.CANCELLED);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(cancelledOrder));

        StockInsufficientEvent event = StockInsufficientEvent.builder().orderId(orderId).build();

        ProcessingResult result = sagaService.handleStockInsufficient(event);

        assertThat(result).isEqualTo(ProcessingResult.ALREADY_PROCESSED);
        verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
    }

    // ─── handleKitchenTicketCreated ───────────────────────────────────────────

    @Test
    @DisplayName("handleKitchenTicketCreated: CONFIRMED→IN_PREPARATION guarda kitchenTicketId")
    void handleKitchenTicketCreated_confirmedOrder_transitionsAndSavesTicketId() {
        UUID ticketId     = UUID.randomUUID();
        Order confirmedOrder = buildOrder(orderId, OrderStatus.CONFIRMED);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(confirmedOrder));
        when(orderRepository.save(any())).thenReturn(confirmedOrder);

        KitchenTicketCreatedEvent event = KitchenTicketCreatedEvent.builder()
                .orderId(orderId)
                .ticketId(ticketId)
                .correlationId("corr-789")
                .build();

        ProcessingResult result = sagaService.handleKitchenTicketCreated(event);

        assertThat(result).isEqualTo(ProcessingResult.SUCCESS);
        assertThat(confirmedOrder.getStatus()).isEqualTo(OrderStatus.IN_PREPARATION);
        assertThat(confirmedOrder.getKitchenTicketId()).isEqualTo(ticketId);
        verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
    }

    @Test
    @DisplayName("handleKitchenTicketCreated: orden ya IN_PREPARATION → ALREADY_PROCESSED")
    void handleKitchenTicketCreated_alreadyInPreparation_returnsAlreadyProcessed() {
        Order inPrepOrder = buildOrder(orderId, OrderStatus.IN_PREPARATION);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(inPrepOrder));

        KitchenTicketCreatedEvent event = KitchenTicketCreatedEvent.builder()
                .orderId(orderId).ticketId(UUID.randomUUID()).build();

        ProcessingResult result = sagaService.handleKitchenTicketCreated(event);

        assertThat(result).isEqualTo(ProcessingResult.ALREADY_PROCESSED);
        verify(orderRepository, never()).save(any());
    }

    // ─── handleOrderReady ─────────────────────────────────────────────────────

    @Test
    @DisplayName("handleOrderReady: IN_PREPARATION→READY")
    void handleOrderReady_inPreparation_transitionsToReady() {
        Order inPrepOrder = buildOrder(orderId, OrderStatus.IN_PREPARATION);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(inPrepOrder));
        when(orderRepository.save(any())).thenReturn(inPrepOrder);

        OrderReadyEvent event = OrderReadyEvent.builder()
                .orderId(orderId)
                .correlationId("corr-abc")
                .build();

        ProcessingResult result = sagaService.handleOrderReady(event);

        assertThat(result).isEqualTo(ProcessingResult.SUCCESS);
        assertThat(inPrepOrder.getStatus()).isEqualTo(OrderStatus.READY);
        verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
    }

    @Test
    @DisplayName("handleOrderReady: orden ya READY → ALREADY_PROCESSED")
    void handleOrderReady_alreadyReady_returnsAlreadyProcessed() {
        Order readyOrder = buildOrder(orderId, OrderStatus.READY);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(readyOrder));

        OrderReadyEvent event = OrderReadyEvent.builder().orderId(orderId).build();

        ProcessingResult result = sagaService.handleOrderReady(event);

        assertThat(result).isEqualTo(ProcessingResult.ALREADY_PROCESSED);
        verify(orderRepository, never()).save(any());
    }

    // ─── getOrderStatus ───────────────────────────────────────────────────────

    @Test
    @DisplayName("getOrderStatus devuelve null si el pedido no existe (sin lanzar excepción)")
    void getOrderStatus_orderNotFound_returnsNull() {
        when(orderRepository.findById(orderId)).thenReturn(Optional.empty());

        OrderStatus status = sagaService.getOrderStatus(orderId);

        assertThat(status).isNull();
    }

    @Test
    @DisplayName("getOrderStatus devuelve el status actual del pedido")
    void getOrderStatus_orderExists_returnsStatus() {
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(pendingOrder));

        OrderStatus status = sagaService.getOrderStatus(orderId);

        assertThat(status).isEqualTo(OrderStatus.PENDING);
    }

    // ─── Helper ───────────────────────────────────────────────────────────────

    private Order buildOrder(UUID id, OrderStatus status) {
        return Order.builder()
                .id(id)
                .customerId(customerId)
                .status(status)
                .totalAmount(BigDecimal.valueOf(150))
                .currency("GTQ")
                .idempotencyKey(UUID.randomUUID().toString())
                .version(0L)
                .build();
    }
}
