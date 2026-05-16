package com.fastorder.order.infrastructure.messaging.consumer;

import com.fastorder.order.application.event.KitchenTicketCreatedEvent;
import com.fastorder.order.application.service.OrderSagaService;
import com.fastorder.order.application.service.OrderSagaService.ProcessingResult;
import com.fastorder.order.domain.exception.OrderNotFoundException;
import com.fastorder.order.domain.exception.RetryableOrderException;
import com.fastorder.order.domain.model.OrderStatus;
import com.fastorder.order.infrastructure.messaging.RabbitMQConstants;
import com.fastorder.order.infrastructure.metrics.OrderMetricsService;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Consumer de {@code kitchen.ticket.created} — transiciona CONFIRMED → IN_PREPARATION.
 *
 * <h2>Flujo</h2>
 * <pre>
 *   kitchen-service crea ticket → publica kitchen.ticket.created
 *       ↓
 *   KitchenTicketConsumer.onMessage()
 *       └── OrderSagaService.handleKitchenTicketCreated()
 *               ├── guarda kitchenTicketId en el pedido
 *               └── CONFIRMED → IN_PREPARATION (sin outbox: kitchen ya publicó)
 * </pre>
 *
 * <p>No se escribe al outbox porque kitchen-service ya publicó
 * {@code kitchen.ticket.created} con wildcard routing key; notification-service
 * lo captura directamente.
 *
 * <h2>Idempotencia</h2>
 * Pre-check: si el pedido ya no está en CONFIRMED, ya fue procesado.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class KitchenTicketConsumer {

    private final OrderSagaService    sagaService;
    private final OrderMetricsService metrics;

    private static final String CONSUMER = "kitchen-ticket";

    @RabbitListener(queues = RabbitMQConstants.QUEUE_KITCHEN_TICKET,
                    containerFactory = "rabbitListenerContainerFactory")
    public void onMessage(KitchenTicketCreatedEvent event, Message amqpMessage) {
        UUID   orderId       = event.getOrderId();
        String correlationId = resolveCorrelationId(amqpMessage, event.getCorrelationId());

        MDC.put("correlationId", correlationId);
        MDC.put("orderId",       orderId != null ? orderId.toString() : "unknown");
        MDC.put("ticketId",      event.getTicketId() != null ? event.getTicketId().toString() : "unknown");
        MDC.put("consumer",      CONSUMER);

        Timer.Sample sample = metrics.startTimer();
        try {
            OrderStatus currentStatus = sagaService.getOrderStatus(orderId);
            if (currentStatus != null && !OrderStatus.CONFIRMED.equals(currentStatus)) {
                log.debug("kitchen.ticket.created: orderId={} ya en status={} — skip idempotente",
                        orderId, currentStatus);
                metrics.recordAlreadyProcessed(CONSUMER);
                return;
            }

            ProcessingResult result = sagaService.handleKitchenTicketCreated(event);

            if (result == ProcessingResult.ALREADY_PROCESSED) {
                log.debug("kitchen.ticket.created: orderId={} — ALREADY_PROCESSED (TX-level)", orderId);
                metrics.recordAlreadyProcessed(CONSUMER);
            } else {
                log.info("kitchen.ticket.created: orderId={} ticketId={} — CONFIRMED→IN_PREPARATION",
                        orderId, event.getTicketId());
            }

        } catch (OrderNotFoundException e) {
            log.error("kitchen.ticket.created: orderId={} NOT FOUND — rechazando a DLQ", orderId, e);
            metrics.recordConsumerFailure(CONSUMER, "order_not_found");
            metrics.recordDlqMessage(CONSUMER);
            throw new AmqpRejectAndDontRequeueException(e.getMessage(), e);

        } catch (OptimisticLockingFailureException e) {
            log.warn("kitchen.ticket.created: orderId={} — OL conflict, reintentando", orderId);
            metrics.recordConsumerFailure(CONSUMER, "optimistic_lock");
            metrics.recordRetry(CONSUMER);
            throw new RetryableOrderException(
                    "OL conflict en kitchen.ticket.created para orderId=" + orderId, e);

        } catch (RetryableOrderException e) {
            log.warn("kitchen.ticket.created: orderId={} — error retryable: {}", orderId, e.getMessage());
            metrics.recordRetry(CONSUMER);
            throw e;

        } catch (IllegalStateException e) {
            log.error("kitchen.ticket.created: orderId={} — transición inválida, rechazando a DLQ: {}",
                    orderId, e.getMessage());
            metrics.recordConsumerFailure(CONSUMER, "invalid_state");
            metrics.recordDlqMessage(CONSUMER);
            throw new AmqpRejectAndDontRequeueException(e.getMessage(), e);

        } finally {
            metrics.stopTimer(sample, CONSUMER);
            MDC.clear();
        }
    }

    private String resolveCorrelationId(Message message, String eventCorrelationId) {
        if (eventCorrelationId != null && !eventCorrelationId.isBlank()) {
            return eventCorrelationId;
        }
        String amqpCorrelationId = message.getMessageProperties().getCorrelationId();
        return (amqpCorrelationId != null && !amqpCorrelationId.isBlank())
                ? amqpCorrelationId
                : UUID.randomUUID().toString();
    }
}
