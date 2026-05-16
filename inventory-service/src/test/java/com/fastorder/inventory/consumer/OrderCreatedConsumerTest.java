package com.fastorder.inventory.consumer;

import com.fastorder.inventory.application.event.OrderCreatedEvent;
import com.fastorder.inventory.application.event.OrderItemData;
import com.fastorder.inventory.application.service.StockReservationService;
import com.fastorder.inventory.domain.exception.InventoryNotFoundException;
import com.fastorder.inventory.domain.exception.RetryableInventoryException;
import com.fastorder.inventory.infrastructure.messaging.consumer.OrderCreatedConsumer;
import com.fastorder.inventory.infrastructure.metrics.MetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("OrderCreatedConsumer — Unit Tests")
class OrderCreatedConsumerTest {

    @Mock private StockReservationService stockReservationService;

    private OrderCreatedConsumer consumer;

    @BeforeEach
    void setUp() {
        MetricsService metrics = new MetricsService(new SimpleMeterRegistry());
        consumer = new OrderCreatedConsumer(stockReservationService, metrics);
    }

    private OrderCreatedEvent validEvent() {
        return OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(UUID.randomUUID())
                .customerId(UUID.randomUUID())
                .correlationId("corr-123")
                .occurredAt(OffsetDateTime.now())
                .items(List.of(OrderItemData.builder()
                        .menuItemId(UUID.randomUUID())
                        .menuItemName("Test Item")
                        .quantity(2)
                        .unitPrice(BigDecimal.TEN)
                        .build()))
                .build();
    }

    @Test
    @DisplayName("procesa exitosamente y no lanza excepción")
    void debeProcessarSinExcepcion() {
        // Given
        OrderCreatedEvent event = validEvent();
        doNothing().when(stockReservationService).processOrderCreated(event);

        // When/Then
        assertThatNoException()
                .isThrownBy(() -> consumer.onOrderCreated(event, "corr-123"));
    }

    @Test
    @DisplayName("InventoryNotFoundException → AmqpRejectAndDontRequeueException (DLQ directo)")
    void debeRechazarSinRetryParaItemNoEncontrado() {
        // Given
        OrderCreatedEvent event = validEvent();
        doThrow(new InventoryNotFoundException(UUID.randomUUID()))
                .when(stockReservationService).processOrderCreated(any());

        // When/Then
        assertThatThrownBy(() -> consumer.onOrderCreated(event, "corr-123"))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("RetryableInventoryException se propaga para que el retry interceptor la maneje")
    void debePropararExcepcionRetryable() {
        // Given
        OrderCreatedEvent event = validEvent();
        doThrow(new RetryableInventoryException("Lock timeout"))
                .when(stockReservationService).processOrderCreated(any());

        // When/Then — la excepción NO es AmqpRejectAndDontRequeue → será reintentada
        assertThatThrownBy(() -> consumer.onOrderCreated(event, "corr-123"))
                .isInstanceOf(RetryableInventoryException.class)
                .isNotInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("evento sin orderId → AmqpRejectAndDontRequeueException")
    void debeRechazarMensajeSinOrderId() {
        // Given — evento inválido
        OrderCreatedEvent event = validEvent();
        event.setOrderId(null);

        // When/Then
        assertThatThrownBy(() -> consumer.onOrderCreated(event, ""))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class)
                .hasMessageContaining("obligatorio");
    }

    @Test
    @DisplayName("evento sin ítems → AmqpRejectAndDontRequeueException")
    void debeRechazarMensajeSinItems() {
        // Given
        OrderCreatedEvent event = validEvent();
        event.setItems(List.of());

        // When/Then
        assertThatThrownBy(() -> consumer.onOrderCreated(event, ""))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("ítem con quantity=0 → AmqpRejectAndDontRequeueException")
    void debeRechazarItemConQuantityCero() {
        // Given
        OrderCreatedEvent event = validEvent();
        event.getItems().get(0).setQuantity(0);

        // When/Then
        assertThatThrownBy(() -> consumer.onOrderCreated(event, ""))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
    }
}
