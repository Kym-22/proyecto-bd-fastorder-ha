package com.fastorder.order.infrastructure.messaging.consumer;

import com.fastorder.order.application.event.StockInsufficientEvent;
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
 * Consumer de {@code stock.insufficient} — rama de compensación de la Saga.
 *
 * <h2>Flujo</h2>
 * <pre>
 *   inventory-service detecta stock insuficiente → publica stock.insufficient
 *       ↓
 *   StockInsufficientConsumer.onMessage()
 *       └── OrderSagaService.handleStockInsufficient()
 *               ├── PENDING → CANCELLED
 *               └── escribe ORDER_CANCELLED al outbox
 * </pre>
 *
 * <p>No se requiere compensación en inventory-service: cuando publica
 * {@code stock.insufficient}, NO había reservado stock, por lo que no hay
 * nada que revertir.
 *
 * <h2>Idempotencia</h2>
 * Pre-check: si el pedido ya no está en PENDING (ya fue cancelado o procesado
 * por otra réplica), se descarta el mensaje.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class StockInsufficientConsumer {

    private final OrderSagaService    sagaService;
    private final OrderMetricsService metrics;

    private static final String CONSUMER = "stock-insufficient";

    @RabbitListener(queues = RabbitMQConstants.QUEUE_STOCK_INSUFFICIENT,
                    containerFactory = "rabbitListenerContainerFactory")
    public void onMessage(StockInsufficientEvent event, Message amqpMessage) {
        UUID   orderId       = event.getOrderId();
        String correlationId = resolveCorrelationId(amqpMessage, event.getCorrelationId());

        MDC.put("correlationId", correlationId);
        MDC.put("orderId",       orderId != null ? orderId.toString() : "unknown");
        MDC.put("consumer",      CONSUMER);

        Timer.Sample sample = metrics.startTimer();
        try {
            // Pre-check: si no está en PENDING, descartamos inmediatamente
            OrderStatus currentStatus = sagaService.getOrderStatus(orderId);
            if (currentStatus != null && !OrderStatus.PENDING.equals(currentStatus)) {
                log.debug("stock.insufficient: orderId={} ya en status={} — skip idempotente",
                        orderId, currentStatus);
                metrics.recordAlreadyProcessed(CONSUMER);
                return;
            }

            ProcessingResult result = sagaService.handleStockInsufficient(event);

            if (result == ProcessingResult.ALREADY_PROCESSED) {
                log.debug("stock.insufficient: orderId={} — ALREADY_PROCESSED (TX-level)", orderId);
                metrics.recordAlreadyProcessed(CONSUMER);
            } else {
                log.info("stock.insufficient: orderId={} procesado — PENDING→CANCELLED", orderId);
            }

        } catch (OrderNotFoundException e) {
            log.error("stock.insufficient: orderId={} NOT FOUND — rechazando a DLQ", orderId, e);
            metrics.recordConsumerFailure(CONSUMER, "order_not_found");
            metrics.recordDlqMessage(CONSUMER);
            throw new AmqpRejectAndDontRequeueException(e.getMessage(), e);

        } catch (OptimisticLockingFailureException e) {
            log.warn("stock.insufficient: orderId={} — OL conflict, reintentando", orderId);
            metrics.recordConsumerFailure(CONSUMER, "optimistic_lock");
            metrics.recordRetry(CONSUMER);
            throw new RetryableOrderException(
                    "OL conflict en stock.insufficient para orderId=" + orderId, e);

        } catch (RetryableOrderException e) {
            log.warn("stock.insufficient: orderId={} — error retryable: {}", orderId, e.getMessage());
            metrics.recordRetry(CONSUMER);
            throw e;

        } catch (IllegalStateException e) {
            log.error("stock.insufficient: orderId={} — transición inválida, rechazando a DLQ: {}",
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
