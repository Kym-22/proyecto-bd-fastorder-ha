package com.fastorder.inventory.consumer;

import com.fastorder.inventory.application.event.OrderCancelledEvent;
import com.fastorder.inventory.application.service.StockReservationService;
import com.fastorder.inventory.domain.exception.InventoryNotFoundException;
import com.fastorder.inventory.domain.exception.RetryableInventoryException;
import com.fastorder.inventory.infrastructure.messaging.consumer.OrderCancelledConsumer;
import com.fastorder.inventory.infrastructure.metrics.MetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;

import java.time.OffsetDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("OrderCancelledConsumer — Unit Tests")
class OrderCancelledConsumerTest {

    @Mock private StockReservationService stockReservationService;

    private OrderCancelledConsumer consumer;

    @BeforeEach
    void setUp() {
        MetricsService metrics = new MetricsService(new SimpleMeterRegistry());
        consumer = new OrderCancelledConsumer(stockReservationService, metrics);
    }

    private OrderCancelledEvent validEvent() {
        return OrderCancelledEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(UUID.randomUUID())
                .correlationId("corr-cancel-123")
                .reason("Cliente canceló el pedido")
                .occurredAt(OffsetDateTime.now())
                .build();
    }

    @Test
    @DisplayName("procesa cancelación exitosamente sin lanzar excepción")
    void debeProcesarCancelacionSinExcepcion() {
        OrderCancelledEvent event = validEvent();
        doNothing().when(stockReservationService).processOrderCancelled(event);

        assertThatNoException()
                .isThrownBy(() -> consumer.onOrderCancelled(event, "corr-cancel-123"));

        verify(stockReservationService).processOrderCancelled(event);
    }

    @Test
    @DisplayName("InventoryNotFoundException → AmqpRejectAndDontRequeueException (DLQ directo, sin retry)")
    void debeRechazarSinRetryParaItemNoEncontrado() {
        OrderCancelledEvent event = validEvent();
        doThrow(new InventoryNotFoundException(UUID.randomUUID()))
                .when(stockReservationService).processOrderCancelled(any());

        assertThatThrownBy(() -> consumer.onOrderCancelled(event, "corr-cancel-123"))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("RetryableInventoryException se propaga para retry interceptor")
    void debePropararExcepcionRetryable() {
        OrderCancelledEvent event = validEvent();
        doThrow(new RetryableInventoryException("Lock timeout al cancelar"))
                .when(stockReservationService).processOrderCancelled(any());

        assertThatThrownBy(() -> consumer.onOrderCancelled(event, "corr-cancel-123"))
                .isInstanceOf(RetryableInventoryException.class)
                .isNotInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("evento sin orderId → AmqpRejectAndDontRequeueException")
    void debeRechazarMensajeSinOrderId() {
        OrderCancelledEvent event = validEvent();
        event.setOrderId(null);

        assertThatThrownBy(() -> consumer.onOrderCancelled(event, ""))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class)
                .hasMessageContaining("obligatorio");
    }

    @Test
    @DisplayName("excepción genérica se propaga para retry (no va directo a DLQ)")
    void debePropararExcepcionGenericaParaRetry() {
        OrderCancelledEvent event = validEvent();
        doThrow(new RuntimeException("DB transient error"))
                .when(stockReservationService).processOrderCancelled(any());

        assertThatThrownBy(() -> consumer.onOrderCancelled(event, "corr-cancel-123"))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("correlationId vacío se toma del evento")
    void debeFuncionarConCorrelationIdVacio() {
        OrderCancelledEvent event = validEvent();
        doNothing().when(stockReservationService).processOrderCancelled(event);

        assertThatNoException()
                .isThrownBy(() -> consumer.onOrderCancelled(event, ""));

        verify(stockReservationService).processOrderCancelled(event);
    }
}
