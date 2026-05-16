package com.fastorder.order.infrastructure.messaging.consumer;

import com.fastorder.order.application.event.StockReservedEvent;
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
@DisplayName("StockReservedConsumer — routing de errores y idempotencia")
class StockReservedConsumerTest {

    @Mock  private OrderSagaService    sagaService;
    @Spy   private OrderMetricsService metrics = new OrderMetricsService(new SimpleMeterRegistry());

    @InjectMocks
    private StockReservedConsumer consumer;

    private UUID             orderId;
    private StockReservedEvent event;
    private Message            amqpMessage;

    @BeforeEach
    void setUp() {
        orderId = UUID.randomUUID();
        event = StockReservedEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(orderId)
                .correlationId("test-corr-" + orderId)
                .occurredAt(OffsetDateTime.now())
                .build();
        amqpMessage = new Message(new byte[0], new MessageProperties());
    }

    // ─── Camino feliz ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("mensaje válido con orden PENDING: procesa correctamente")
    void onMessage_pendingOrder_processesSuccessfully() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockReserved(event)).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService).handleStockReserved(event);
    }

    // ─── Pre-check idempotencia ───────────────────────────────────────────────

    @Test
    @DisplayName("pre-check: orden ya CONFIRMED → skip sin llamar al handler")
    void onMessage_orderAlreadyConfirmed_skipsProcessing() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.CONFIRMED);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService, never()).handleStockReserved(any());
        verify(metrics).recordAlreadyProcessed("stock-reserved");
    }

    @Test
    @DisplayName("pre-check: orden nula (nueva) → pasa al handler")
    void onMessage_statusNull_passesThrough() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(null);
        when(sagaService.handleStockReserved(event)).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService).handleStockReserved(event);
    }

    // ─── Handler devuelve ALREADY_PROCESSED ──────────────────────────────────

    @Test
    @DisplayName("handler devuelve ALREADY_PROCESSED → registra métrica y no lanza excepción")
    void onMessage_handlerReturnsAlreadyProcessed_recordsMetric() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockReserved(event)).thenReturn(ProcessingResult.ALREADY_PROCESSED);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(metrics).recordAlreadyProcessed("stock-reserved");
    }

    // ─── OrderNotFoundException (non-retryable → DLQ) ─────────────────────────

    @Test
    @DisplayName("OrderNotFoundException → AmqpRejectAndDontRequeueException (→ DLQ)")
    void onMessage_orderNotFound_rejectsToDeadLetter() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(null);
        when(sagaService.handleStockReserved(event))
                .thenThrow(new OrderNotFoundException(orderId));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);

        verify(metrics).recordConsumerFailure("stock-reserved", "order_not_found");
        verify(metrics).recordDlqMessage("stock-reserved");
    }

    // ─── OptimisticLockingFailureException (retryable) ────────────────────────

    @Test
    @DisplayName("OptimisticLockingFailureException → RetryableOrderException (retryable)")
    void onMessage_optimisticLockConflict_throwsRetryableException() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockReserved(event))
                .thenThrow(new OptimisticLockingFailureException("OL conflict"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(RetryableOrderException.class)
                .hasMessageContaining(orderId.toString());

        verify(metrics).recordConsumerFailure("stock-reserved", "optimistic_lock");
        verify(metrics).recordRetry("stock-reserved");
    }

    // ─── RetryableOrderException (retryable) ──────────────────────────────────

    @Test
    @DisplayName("RetryableOrderException → se relanza para que el interceptor reintente")
    void onMessage_retryableException_rethrows() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockReserved(event))
                .thenThrow(new RetryableOrderException("error transitorio"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(RetryableOrderException.class);

        verify(metrics).recordRetry("stock-reserved");
    }

    // ─── IllegalStateException (non-retryable → DLQ) ──────────────────────────

    @Test
    @DisplayName("IllegalStateException (transición inválida) → AmqpRejectAndDontRequeueException")
    void onMessage_invalidStateTransition_rejectsToDeadLetter() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockReserved(event))
                .thenThrow(new IllegalStateException("Transición inválida: CANCELLED → CONFIRMED"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);

        verify(metrics).recordConsumerFailure("stock-reserved", "invalid_state");
        verify(metrics).recordDlqMessage("stock-reserved");
    }

    // ─── Timer y MDC ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("timer se registra incluso cuando ocurre una excepción")
    void onMessage_exceptionPath_timerIsStillRecorded() {
        when(sagaService.getOrderStatus(orderId)).thenReturn(null);
        when(sagaService.handleStockReserved(event))
                .thenThrow(new OrderNotFoundException(orderId));

        try {
            consumer.onMessage(event, amqpMessage);
        } catch (AmqpRejectAndDontRequeueException ignored) {}

        verify(metrics).startTimer();
        verify(metrics).stopTimer(any(), eq("stock-reserved"));
    }

    @Test
    @DisplayName("correlationId se extrae de AMQP headers si no viene en el evento")
    void onMessage_missingEventCorrelationId_usesAmqpHeader() {
        StockReservedEvent eventWithoutCorrelation = StockReservedEvent.builder()
                .orderId(orderId)
                .correlationId(null)
                .build();

        MessageProperties props = new MessageProperties();
        props.setCorrelationId("amqp-corr-id");
        Message amqpWithHeader = new Message(new byte[0], props);

        when(sagaService.getOrderStatus(orderId)).thenReturn(OrderStatus.PENDING);
        when(sagaService.handleStockReserved(any())).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(eventWithoutCorrelation, amqpWithHeader))
                .doesNotThrowAnyException();
    }
}
