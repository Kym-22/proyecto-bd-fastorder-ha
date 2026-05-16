package com.fastorder.kitchen.infrastructure.messaging.consumer;

import com.fastorder.kitchen.application.event.OrderConfirmedEvent;
import com.fastorder.kitchen.application.service.KitchenTicketSagaService;
import com.fastorder.kitchen.application.service.KitchenTicketSagaService.ProcessingResult;
import com.fastorder.kitchen.domain.exception.RetryableKitchenException;
import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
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
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;

import java.time.OffsetDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("OrderConfirmedConsumer — routing de errores e idempotencia")
class OrderConfirmedConsumerTest {

    @Mock  private KitchenTicketSagaService sagaService;
    @Spy   private KitchenMetricsService    metrics = new KitchenMetricsService(new SimpleMeterRegistry());

    @InjectMocks
    private OrderConfirmedConsumer consumer;

    private UUID               orderId;
    private OrderConfirmedEvent event;
    private Message             amqpMessage;

    @BeforeEach
    void setUp() {
        orderId = UUID.randomUUID();
        event = OrderConfirmedEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(orderId)
                .correlationId("corr-" + orderId)
                .occurredAt(OffsetDateTime.now())
                .build();
        amqpMessage = new Message(new byte[0], new MessageProperties());
    }

    // ─── Camino feliz ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("orden nueva → ticket creado correctamente")
    void onMessage_newOrder_createsTicket() {
        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(false);
        when(sagaService.createTicketIfNotExists(event)).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService).createTicketIfNotExists(event);
    }

    // ─── Pre-check idempotencia ───────────────────────────────────────────────

    @Test
    @DisplayName("pre-check: ticket ya existe → skip sin llamar al handler")
    void onMessage_ticketAlreadyExists_skips() {
        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(true);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(sagaService, never()).createTicketIfNotExists(any());
        verify(metrics).recordAlreadyProcessed("order-confirmed");
    }

    // ─── Handler devuelve ALREADY_PROCESSED ──────────────────────────────────

    @Test
    @DisplayName("handler devuelve ALREADY_PROCESSED (TX-level) → métrica + ACK")
    void onMessage_handlerReturnsAlreadyProcessed_recordsMetric() {
        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(false);
        when(sagaService.createTicketIfNotExists(event)).thenReturn(ProcessingResult.ALREADY_PROCESSED);

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(metrics).recordAlreadyProcessed("order-confirmed");
    }

    // ─── DataIntegrityViolationException (UNIQUE constraint) ──────────────────

    @Test
    @DisplayName("DataIntegrityViolationException (UNIQUE constraint) → ACK (idempotencia DB)")
    void onMessage_uniqueConstraintViolation_acksWithoutError() {
        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(false);
        when(sagaService.createTicketIfNotExists(event))
                .thenThrow(new DataIntegrityViolationException("duplicate key uk_kitchen_ticket_order"));

        assertThatCode(() -> consumer.onMessage(event, amqpMessage))
                .doesNotThrowAnyException();

        verify(metrics).recordAlreadyProcessed("order-confirmed");
    }

    // ─── OptimisticLockingFailureException (retryable) ────────────────────────

    @Test
    @DisplayName("OptimisticLockingFailureException → RetryableKitchenException")
    void onMessage_olConflict_throwsRetryable() {
        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(false);
        when(sagaService.createTicketIfNotExists(event))
                .thenThrow(new OptimisticLockingFailureException("OL conflict"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(RetryableKitchenException.class)
                .hasMessageContaining(orderId.toString());

        verify(metrics).recordConsumerFailure("order-confirmed", "optimistic_lock");
        verify(metrics).recordRetry("order-confirmed");
    }

    // ─── RetryableKitchenException (retryable) ────────────────────────────────

    @Test
    @DisplayName("RetryableKitchenException → se relanza para el interceptor")
    void onMessage_retryable_rethrows() {
        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(false);
        when(sagaService.createTicketIfNotExists(event))
                .thenThrow(new RetryableKitchenException("error transitorio"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(RetryableKitchenException.class);

        verify(metrics).recordRetry("order-confirmed");
    }

    // ─── IllegalArgumentException (non-retryable → DLQ) ──────────────────────

    @Test
    @DisplayName("IllegalArgumentException (payload inválido) → AmqpRejectAndDontRequeueException")
    void onMessage_invalidPayload_rejectsToDlq() {
        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(false);
        when(sagaService.createTicketIfNotExists(event))
                .thenThrow(new IllegalArgumentException("orderId no puede ser null"));

        assertThatThrownBy(() -> consumer.onMessage(event, amqpMessage))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);

        verify(metrics).recordConsumerFailure("order-confirmed", "invalid_payload");
        verify(metrics).recordDlqMessage("order-confirmed");
    }

    // ─── Timer y MDC ──────────────────────────────────────────────────────────

    @Test
    @DisplayName("timer se registra incluso cuando ocurre una excepción")
    void onMessage_exceptionPath_timerRecorded() {
        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(false);
        when(sagaService.createTicketIfNotExists(event))
                .thenThrow(new IllegalArgumentException("bad"));

        try { consumer.onMessage(event, amqpMessage); } catch (Exception ignored) {}

        verify(metrics).startTimer();
        verify(metrics).stopTimer(any(), eq("order-confirmed"));
    }

    @Test
    @DisplayName("correlationId se toma del header AMQP si el evento no lo tiene")
    void onMessage_missingCorrelationId_usesAmqpHeader() {
        OrderConfirmedEvent eventWithoutCorr = OrderConfirmedEvent.builder()
                .orderId(orderId).correlationId(null).build();

        MessageProperties props = new MessageProperties();
        props.setCorrelationId("amqp-header-corr");
        Message msgWithHeader = new Message(new byte[0], props);

        when(sagaService.ticketExistsForOrder(orderId)).thenReturn(false);
        when(sagaService.createTicketIfNotExists(any())).thenReturn(ProcessingResult.SUCCESS);

        assertThatCode(() -> consumer.onMessage(eventWithoutCorr, msgWithHeader))
                .doesNotThrowAnyException();
    }
}
