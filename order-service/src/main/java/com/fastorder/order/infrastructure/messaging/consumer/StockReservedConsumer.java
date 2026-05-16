package com.fastorder.order.infrastructure.messaging.consumer;

import com.fastorder.order.application.event.StockReservedEvent;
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
 * Consumer de {@code stock.reserved} — cierra el primer paso de la Saga.
 *
 * <h2>Flujo</h2>
 * <pre>
 *   inventory-service publica stock.reserved
 *       ↓
 *   StockReservedConsumer.onMessage()
 *       ├── pre-check (sin TX): getOrderStatus() → si no PENDING → skip
 *       └── OrderSagaService.handleStockReserved()
 *               ├── re-check dentro de TX (TOCTOU)
 *               ├── PENDING → CONFIRMED
 *               └── escribe ORDER_CONFIRMED al outbox
 * </pre>
 *
 * <h2>Idempotencia de dos capas</h2>
 * <ol>
 *   <li><b>Pre-check</b>: antes de abrir la TX pesada, se consulta el estado actual.
 *       Si el pedido ya no está en PENDING, es un duplicado → ack sin procesar.</li>
 *   <li><b>Re-check en TX</b>: REPEATABLE_READ + {@code @Version} OL protegen
 *       contra la condición de carrera TOCTOU entre réplicas.</li>
 * </ol>
 *
 * <h2>Estrategia de errores</h2>
 * <ul>
 *   <li>{@link OrderNotFoundException} — non-retryable: el pedido no existe en DB.
 *       Se rechaza directamente (→ DLQ).</li>
 *   <li>{@link OptimisticLockingFailureException} — retryable: conflicto de OL,
 *       otra réplica ganó el COMMIT. El retry interceptor reintenta 3 veces con
 *       backoff exponencial (500ms → 1s → 2s); si se agotan → DLQ.</li>
 *   <li>{@link RetryableOrderException} — retryable: error transitorio (serialización,
 *       conexión DB). Mismo flujo de retry que OL.</li>
 *   <li>{@link IllegalStateException} — non-retryable: transición de estado inválida.
 *       Indica un bug o un evento fuera de orden irrecuperable → DLQ.</li>
 * </ul>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class StockReservedConsumer {

    private final OrderSagaService    sagaService;
    private final OrderMetricsService metrics;

    private static final String CONSUMER = "stock-reserved";

    @RabbitListener(queues = RabbitMQConstants.QUEUE_STOCK_RESERVED,
                    containerFactory = "rabbitListenerContainerFactory")
    public void onMessage(StockReservedEvent event, Message amqpMessage) {
        UUID   orderId       = event.getOrderId();
        String correlationId = resolveCorrelationId(amqpMessage, event.getCorrelationId());

        MDC.put("correlationId", correlationId);
        MDC.put("orderId",       orderId != null ? orderId.toString() : "unknown");
        MDC.put("consumer",      CONSUMER);

        Timer.Sample sample = metrics.startTimer();
        try {
            // ── Capa 1: pre-check sin TX pesada (fast-path idempotencia) ────────
            OrderStatus currentStatus = sagaService.getOrderStatus(orderId);
            if (currentStatus != null && !OrderStatus.PENDING.equals(currentStatus)) {
                log.debug("stock.reserved: orderId={} ya en status={} — skip idempotente",
                        orderId, currentStatus);
                metrics.recordAlreadyProcessed(CONSUMER);
                return;
            }

            // ── Capa 2: re-check + transición dentro de TX ───────────────────────
            ProcessingResult result = sagaService.handleStockReserved(event);

            if (result == ProcessingResult.ALREADY_PROCESSED) {
                log.debug("stock.reserved: orderId={} — ALREADY_PROCESSED (TX-level)", orderId);
                metrics.recordAlreadyProcessed(CONSUMER);
            } else {
                log.info("stock.reserved: orderId={} procesado exitosamente — PENDING→CONFIRMED", orderId);
            }

        } catch (OrderNotFoundException e) {
            log.error("stock.reserved: orderId={} NOT FOUND — rechazando a DLQ", orderId, e);
            metrics.recordConsumerFailure(CONSUMER, "order_not_found");
            metrics.recordDlqMessage(CONSUMER);
            throw new AmqpRejectAndDontRequeueException(e.getMessage(), e);

        } catch (OptimisticLockingFailureException e) {
            // Conflicto de OL: otra réplica commiteó primero → retryable
            log.warn("stock.reserved: orderId={} — OptimisticLockingFailure, reintentando (correlationId={})",
                    orderId, correlationId);
            metrics.recordConsumerFailure(CONSUMER, "optimistic_lock");
            metrics.recordRetry(CONSUMER);
            throw new RetryableOrderException(
                    "OL conflict en stock.reserved para orderId=" + orderId, e);

        } catch (RetryableOrderException e) {
            log.warn("stock.reserved: orderId={} — error retryable: {}", orderId, e.getMessage());
            metrics.recordRetry(CONSUMER);
            throw e;

        } catch (IllegalStateException e) {
            log.error("stock.reserved: orderId={} — transición inválida, rechazando a DLQ: {}",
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
