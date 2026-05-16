package com.fastorder.order.infrastructure.messaging.consumer;

import com.fastorder.order.application.event.StockInsufficientEvent;
import com.fastorder.order.application.service.OrderSagaService;
import com.fastorder.order.application.service.OrderSagaService.ProcessingResult;
import com.fastorder.order.domain.exception.OrderNotFoundException;
import com.fastorder.order.domain.exception.RetryableOrderException;
import com.fastorder.order.domain.model.OrderStatus;
import com.fastorder.order.infrastructure.metrics.OrderMetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.dao.OptimisticLockingFailureException;

import java.time.OffsetDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("StockInsufficientConsumer — rama de compensación de la Saga")
class StockInsufficientConsumerTest {

    @Mock  private OrderSagaService    sagaService;
    @Spy   private OrderMetricsService metrics = new OrderMetricsService(new SimpleMeterRegistry());

    @InjectMocks
    private StockInsufficientConsumer consumer;

    private UUID                 orderId;
    private StockInsufficientEvent event;
    private Message                amqpMessage;

    @BeforeEach
    void setUp() {
        orderId = UUID.randomUUID();
        event = StockInsufficientEvent.builder()
                .orderId(orderId)
                .correlationId("corr-" + orderId)
                .occurredAt(OffsetDateTime.now())
                .build();
        amqpMessage = new Message(new byte[0], new MessageProperties());
    }

    @Test
    @DisplayName("orden PENDING: cancela correctamente")
    void onMessage_pendingOrder_cancels() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockInsufficient(event)).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService).handleStockInsufficient(event);
    }

    @Test
    @DisplayName("pre-check: orden ya CANCELLED → skip (idempotencia)")
    void onMessage_alreadyCancelled_skips() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.CANCELLED);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService, never()).handleStockInsufficient(any());
        verify(metrics).recordAlreadyProcessed("stock-insufficient");
    }

    @Test
    @DisplayName("orden no encontrada → DLQ inmediato")
    void onMessage_orderNotFound_rejectsToDlq() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(null);
        when(sagaService.handleStockInsufficient(event))
                .thenThrow(new OrderNotFoundException(orderId));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);

        verify(metrics).recordDlqMessage("stock-insufficient");
    }

    @Test
    @DisplayName("OptimisticLockingFailureException → RetryableOrderException")
    void onMessage_olConflict_throwsRetryable() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockInsufficient(event))
                .thenThrow(new OptimisticLockingFailureException("OL"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(RetryableOrderException.class);

        verify(metrics).recordConsumerFailure("stock-insufficient", "optimistic_lock");
    }

    @Test
    @DisplayName("IllegalStateException → DLQ (transición inválida no recuperable)")
    void onMessage_invalidState_rejectsToDlq() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockInsufficient(event))
                .thenThrow(new IllegalStateException("Transición inválida"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);

        verify(metrics).recordConsumerFailure("stock-insufficient", "invalid_state");
    }
}
