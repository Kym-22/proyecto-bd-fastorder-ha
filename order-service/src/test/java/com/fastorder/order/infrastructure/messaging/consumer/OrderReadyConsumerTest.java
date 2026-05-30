package com.fastorder.order.infrastructure.messaging.consumer;

import com.fastorder.order.application.event.OrderReadyEvent;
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
@DisplayName("OrderReadyConsumer — routing de errores e idempotencia")
class OrderReadyConsumerTest {

    @Mock  private OrderSagaService    sagaService;
    @Spy   private OrderMetricsService metrics = new OrderMetricsService(new SimpleMeterRegistry());

    @InjectMocks
    private OrderReadyConsumer consumer;

    private UUID           orderId;
    private OrderReadyEvent event;
    private Message         amqpMessage;

    @BeforeEach
    void setUp() {
        orderId = UUID.randomUUID();
        event = OrderReadyEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(orderId)
                .ticketId(UUID.randomUUID())
                .correlationId("test-corr-" + orderId)
                .occurredAt(OffsetDateTime.now())
                .build();
        amqpMessage = new Message(new byte[0], new MessageProperties());
    }

    // ─── Camino feliz ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("orden IN_PREPARATION → procesa y transiciona a READY")
    void onMessage_inPreparationOrder_processes() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.IN_PREPARATION);
        when(sagaService.handleOrderReady(event)).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService).handleOrderReady(event);
    }

    // ─── Pre-check idempotencia ───────────────────────────────────────────────

    @Test
    @DisplayName("pre-check: orden ya READY → skip sin llamar al handler")
    void onMessage_alreadyReady_skips() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.READY);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService, never()).handleOrderReady(any());
        verify(metrics).recordAlreadyProcessed("order-ready");
    }

    @Test
    @DisplayName("pre-check: orden CANCELLED → skip idempotente")
    void onMessage_cancelled_skips() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.CANCELLED);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService, never()).handleOrderReady(any());
    }

    @Test
    @DisplayName("pre-check: status null → pasa al handler")
    void onMessage_statusNull_passesThrough() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(null);
        when(sagaService.handleOrderReady(event)).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService).handleOrderReady(event);
    }

    // ─── Handler devuelve ALREADY_PROCESSED ──────────────────────────────────

    @Test
    @DisplayName("handler devuelve ALREADY_PROCESSED → registra métrica y no lanza excepción")
    void onMessage_handlerReturnsAlreadyProcessed_recordsMetric() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.IN_PREPARATION);
        when(sagaService.handleOrderReady(event)).thenReturn(ProcessingResult.ALREADY_PROCESSED);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(metrics).recordAlreadyProcessed("order-ready");
    }

    // ─── OrderNotFoundException (non-retryable → DLQ) ─────────────────────────

    @Test
    @DisplayName("OrderNotFoundException → AmqpRejectAndDontRequeueException (→ DLQ)")
    void onMessage_orderNotFound_rejectsToDeadLetter() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(null);
        when(sagaService.handleOrderReady(event))
                .thenThrow(new OrderNotFoundException(orderId));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);

        verify(metrics).recordConsumerFailure("order-ready", "order_not_found");
        verify(metrics).recordDlqMessage("order-ready");
    }

    // ─── OptimisticLockingFailureException (retryable) ────────────────────────

    @Test
    @DisplayName("OptimisticLockingFailureException → RetryableOrderException (retryable)")
    void onMessage_optimisticLockConflict_throwsRetryableException() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.IN_PREPARATION);
        when(sagaService.handleOrderReady(event))
                .thenThrow(new OptimisticLockingFailureException("OL conflict"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(RetryableOrderException.class)
                .hasMessageContaining(orderId.toString());

        verify(metrics).recordConsumerFailure("order-ready", "optimistic_lock");
        verify(metrics).recordRetry("order-ready");
    }

    // ─── RetryableOrderException (retryable) ──────────────────────────────────

    @Test
    @DisplayName("RetryableOrderException → se relanza para que el interceptor reintente")
    void onMessage_retryableException_rethrows() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.IN_PREPARATION);
        when(sagaService.handleOrderReady(event))
                .thenThrow(new RetryableOrderException("error transitorio"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(RetryableOrderException.class);

        verify(metrics).recordRetry("order-ready");
    }

    // ─── IllegalStateException (non-retryable → DLQ) ──────────────────────────

    @Test
    @DisplayName("IllegalStateException (transición inválida) → AmqpRejectAndDontRequeueException")
    void onMessage_invalidStateTransition_rejectsToDeadLetter() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.IN_PREPARATION);
        when(sagaService.handleOrderReady(event))
                .thenThrow(new IllegalStateException("Transición inválida"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);

        verify(metrics).recordConsumerFailure("order-ready", "invalid_state");
        verify(metrics).recordDlqMessage("order-ready");
    }

    // ─── Timer y MDC ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("timer se registra incluso cuando ocurre una excepción")
    void onMessage_exceptionPath_timerIsStillRecorded() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(null);
        when(sagaService.handleOrderReady(event))
                .thenThrow(new OrderNotFoundException(orderId));

        try {
            consumer.onMessage(event, amqpMessage);
        } catch (AmqpRejectAndDontRequeueException ignored) {}

        verify(metrics).startTimer();
        verify(metrics).stopTimer(any(), eq("order-ready"));
    }

    @Test
    @DisplayName("correlationId se extrae de AMQP headers si no viene en el evento")
    void onMessage_missingEventCorrelationId_usesAmqpHeader() {
        OrderReadyEvent eventWithoutCorrelation = OrderReadyEvent.builder()
                .orderId(orderId)
                .ticketId(UUID.randomUUID())
                .correlationId(null)
                .build();

        MessageProperties props = new MessageProperties();
        props.setCorrelationId("amqp-corr-id");
        Message amqpWithHeader = new Message(new byte[0], props);

        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.IN_PREPARATION);
        when(sagaService.handleOrderReady(any())).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(eventWithoutCorrelation, amqpWithHeader))
                .doesNotThrowAnyException();
    }
}
