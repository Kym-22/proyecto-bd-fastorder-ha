package com.fastorder.kitchen.infrastructure.messaging.consumer;

import com.fastorder.kitchen.application.event.OrderConfirmedEvent;
import com.fastorder.kitchen.application.service.KitchenTicketSagaService;
import com.fastorder.kitchen.application.service.KitchenTicketSagaService.ProcessingResult;
import com.fastorder.kitchen.domain.exception.RetryableKitchenException;
import com.fastorder.kitchen.infrastructure.messaging.RabbitMQConstants;
import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Consumer de {@code order.confirmed} — abre el tramo kitchen-service de la Saga.
 *
 * <h2>Flujo completo</h2>
 * <pre>
 *   order-service publica order.confirmed (vía outbox)
 *       ↓
 *   OrderConfirmedConsumer.onMessage()
 *       ├── pre-check: ticketExistsForOrder() → skip si ya existe
 *       └── KitchenTicketSagaService.createTicketIfNotExists()
 *               ├── re-check TOCTOU (REPEATABLE_READ)
 *               ├── INSERT kitchen_ticket + ticket_items (cascade)
 *               └── INSERT outbox: KITCHEN_TICKET_CREATED (routing: kitchen.ticket.created)
 *                       ↓ (OutboxRelayScheduler)
 *                   order-service ← kitchen.ticket.created → CONFIRMED→IN_PREPARATION
 * </pre>
 *
 * <h2>Idempotencia de tres capas</h2>
 * <ol>
 *   <li><b>Pre-check</b> (sin TX): si el ticket ya existe → ACK inmediato</li>
 *   <li><b>Re-check en TX</b>: REPEATABLE_READ protege contra TOCTOU entre réplicas</li>
 *   <li><b>UNIQUE constraint</b> (order_id): si dos réplicas pasan ambas capas simultáneamente,
 *       solo una puede hacer COMMIT. La otra recibe {@code DataIntegrityViolationException}
 *       → el consumer la captura y hace ACK (idempotencia a nivel DB).</li>
 * </ol>
 *
 * <h2>Estrategia de errores</h2>
 * <ul>
 *   <li>{@code DataIntegrityViolationException} — UNIQUE constraint violado → ALREADY_PROCESSED → ACK</li>
 *   <li>{@code OptimisticLockingFailureException} — retryable → retry interceptor (3x, backoff exp)</li>
 *   <li>{@code RetryableKitchenException} — retryable → mismo flujo</li>
 *   <li>{@code IllegalArgumentException} (payload malformado) — non-retryable → DLQ</li>
 *   <li>{@code IllegalStateException} (transición inválida) — non-retryable → DLQ</li>
 * </ul>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderConfirmedConsumer {

    private final KitchenTicketSagaService sagaService;
    private final KitchenMetricsService    metrics;

    private static final String CONSUMER = "order-confirmed";

    @RabbitListener(queues = RabbitMQConstants.QUEUE_ORDER_CONFIRMED,
                    containerFactory = "rabbitListenerContainerFactory")
    public void onMessage(OrderConfirmedEvent event, Message amqpMessage) {
        UUID   orderId       = event.getOrderId();
        String correlationId = resolveCorrelationId(amqpMessage, event.getCorrelationId());

        MDC.put("correlationId", correlationId);
        MDC.put("orderId",       orderId != null ? orderId.toString() : "unknown");
        MDC.put("consumer",      CONSUMER);

        Timer.Sample sample = metrics.startTimer();
        try {
            // ── Capa 1: pre-check rápido (sin TX pesada) ─────────────────────
            if (sagaService.ticketExistsForOrder(orderId)) {
                log.debug("order.confirmed: orderId={} ya tiene ticket — skip idempotente", orderId);
                metrics.recordAlreadyProcessed(CONSUMER);
                return;
            }

            // ── Capa 2+3: creación transaccional con re-check TOCTOU ──────────
            ProcessingResult result = sagaService.createTicketIfNotExists(event);

            if (result == ProcessingResult.ALREADY_PROCESSED) {
                log.debug("order.confirmed: orderId={} — ALREADY_PROCESSED (TX-level)", orderId);
                metrics.recordAlreadyProcessed(CONSUMER);
            } else {
                log.info("order.confirmed: orderId={} correlationId={} — ticket creado y en cola",
                        orderId, correlationId);
            }

        } catch (DataIntegrityViolationException e) {
            // UNIQUE constraint (order_id) violado — otra réplica ganó la carrera
            // Es idempotencia a nivel DB → ACK sin error
            log.info("order.confirmed: orderId={} — UNIQUE constraint (ticket ya existe por otra réplica) — skip",
                    orderId);
            metrics.recordAlreadyProcessed(CONSUMER);

        } catch (OptimisticLockingFailureException e) {
            log.warn("order.confirmed: orderId={} — OL conflict, reintentando (correlationId={})",
                    orderId, correlationId);
            metrics.recordConsumerFailure(CONSUMER, "optimistic_lock");
            metrics.recordRetry(CONSUMER);
            throw new RetryableKitchenException(
                    "OL conflict en order.confirmed para orderId=" + orderId, e);

        } catch (RetryableKitchenException e) {
            log.warn("order.confirmed: orderId={} — error retryable: {}", orderId, e.getMessage());
            metrics.recordRetry(CONSUMER);
            throw e;

        } catch (IllegalArgumentException e) {
            // Payload malformado — no reintentamos (poisoned message)
            log.error("order.confirmed: orderId={} — payload inválido, rechazando a DLQ: {}",
                    orderId, e.getMessage());
            metrics.recordConsumerFailure(CONSUMER, "invalid_payload");
            metrics.recordDlqMessage(CONSUMER);
            throw new AmqpRejectAndDontRequeueException(e.getMessage(), e);

        } catch (IllegalStateException e) {
            log.error("order.confirmed: orderId={} — estado inválido, rechazando a DLQ: {}",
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
