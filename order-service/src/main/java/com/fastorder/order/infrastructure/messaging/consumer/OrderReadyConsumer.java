package com.fastorder.order.infrastructure.messaging.consumer;

import com.fastorder.order.application.event.OrderReadyEvent;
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
 * Consumer de {@code order.ready} — transiciona IN_PREPARATION → READY.
 *
 * <h2>Flujo</h2>
 * <pre>
 *   kitchen-service termina preparación → publica order.ready
 *       ↓
 *   OrderReadyConsumer.onMessage()
 *       └── OrderSagaService.handleOrderReady()
 *               └── IN_PREPARATION → READY (sin outbox: kitchen ya publicó)
 * </pre>
 *
 * <p>La Saga finaliza aquí. El pedido queda en READY esperando ser
 * entregado (DELIVERED) por un proceso externo (delivery-service o
 * confirmación manual del staff).
 *
 * <p>notification-service recibe {@code order.ready} directamente de
 * kitchen-service vía wildcard → no se necesita re-publicar.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderReadyConsumer {

    private final OrderSagaService    sagaService;
    private final OrderMetricsService metrics;

    private static final String CONSUMER = "order-ready";

    @RabbitListener(queues = RabbitMQConstants.QUEUE_ORDER_READY,
                    containerFactory = "rabbitListenerContainerFactory")
    public void onMessage(OrderReadyEvent event, Message amqpMessage) {
        UUID   orderId       = event.getOrderId();
        String correlationId = resolveCorrelationId(amqpMessage, event.getCorrelationId());

        MDC.put("correlationId", correlationId);
        MDC.put("orderId",       orderId != null ? orderId.toString() : "unknown");
        MDC.put("consumer",      CONSUMER);

        Timer.Sample sample = metrics.startTimer();
        try {
            OrderStatus currentStatus = sagaService.getOrderStatus(orderId);
            if (currentStatus != null && !OrderStatus.IN_PREPARATION.equals(currentStatus)) {
                log.debug("order.ready: orderId={} ya en status={} — skip idempotente",
                        orderId, currentStatus);
                metrics.recordAlreadyProcessed(CONSUMER);
                return;
            }

            ProcessingResult result = sagaService.handleOrderReady(event);

            if (result == ProcessingResult.ALREADY_PROCESSED) {
                log.debug("order.ready: orderId={} — ALREADY_PROCESSED (TX-level)", orderId);
                metrics.recordAlreadyProcessed(CONSUMER);
            } else {
                log.info("order.ready: orderId={} — IN_PREPARATION→READY (Saga completada)", orderId);
            }

        } catch (OrderNotFoundException e) {
            log.error("order.ready: orderId={} NOT FOUND — rechazando a DLQ", orderId, e);
            metrics.recordConsumerFailure(CONSUMER, "order_not_found");
            metrics.recordDlqMessage(CONSUMER);
            throw new AmqpRejectAndDontRequeueException(e.getMessage(), e);

        } catch (OptimisticLockingFailureException e) {
            log.warn("order.ready: orderId={} — OL conflict, reintentando", orderId);
            metrics.recordConsumerFailure(CONSUMER, "optimistic_lock");
            metrics.recordRetry(CONSUMER);
            throw new RetryableOrderException(
                    "OL conflict en order.ready para orderId=" + orderId, e);

        } catch (RetryableOrderException e) {
            log.warn("order.ready: orderId={} — error retryable: {}", orderId, e.getMessage());
            metrics.recordRetry(CONSUMER);
            throw e;

        } catch (IllegalStateException e) {
            log.error("order.ready: orderId={} — transición inválida, rechazando a DLQ: {}",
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
