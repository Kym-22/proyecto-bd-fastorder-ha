package com.fastorder.inventory.infrastructure.messaging.consumer;

import com.fastorder.inventory.application.event.OrderCreatedEvent;
import com.fastorder.inventory.application.service.StockReservationService;
import com.fastorder.inventory.domain.exception.InventoryNotFoundException;
import com.fastorder.inventory.infrastructure.messaging.RabbitMQConstants;
import com.fastorder.inventory.infrastructure.metrics.MetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Consumer de mensajes {@code order.created}.
 *
 * <h2>Flujo de procesamiento</h2>
 * <pre>
 *   order.created (RabbitMQ)
 *       │
 *       ▼
 *   [idempotency check] ──→ ya procesado → ACK (return)
 *       │
 *       ▼
 *   [acquire Redis locks] ──→ timeout → RetryableInventoryException → retry interceptor
 *       │
 *       ▼
 *   [load inventory + verify stock]
 *       │
 *       ├── stock OK → reserve all + write stock.reserved outbox → ACK
 *       └── stock KO → write stock.insufficient outbox → ACK
 * </pre>
 *
 * <h2>Excepciones y su manejo</h2>
 * <ul>
 *   <li>{@link com.fastorder.inventory.domain.exception.RetryableInventoryException}
 *       — lock timeout, DB connection → propagada al retry interceptor (3 reintentos + DLQ)</li>
 *   <li>{@link InventoryNotFoundException}
 *       — ítem no existe en BD → AmqpRejectAndDontRequeueException (DLQ directa, sin retry)</li>
 *   <li>{@link org.springframework.orm.ObjectOptimisticLockingFailureException}
 *       — conflicto OL @Version → propagada al retry interceptor (retryable)</li>
 *   <li>Cualquier otra RuntimeException → retry interceptor → DLQ tras agotar intentos</li>
 * </ul>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderCreatedConsumer {

    private final StockReservationService stockReservationService;
    private final MetricsService          metrics;

    @RabbitListener(
            queues           = RabbitMQConstants.QUEUE_ORDER_CREATED,
            containerFactory = "rabbitListenerContainerFactory"
    )
    public void onOrderCreated(
            OrderCreatedEvent event,
            @Header(value = "X-Correlation-Id", required = false, defaultValue = "") String correlationId) {

        String orderId = event.getOrderId() != null ? event.getOrderId().toString() : "unknown";

        // MDC para trazabilidad en logs JSON (correlationId propagado desde el gateway)
        MDC.put("correlationId", correlationId.isBlank()
                ? (event.getCorrelationId() != null ? event.getCorrelationId() : "N/A")
                : correlationId);
        MDC.put("orderId",     orderId);
        MDC.put("eventId",     event.getEventId() != null ? event.getEventId().toString() : "N/A");
        MDC.put("consumerQueue", RabbitMQConstants.QUEUE_ORDER_CREATED);

        try {
            validateEvent(event);

            log.info("order.created recibido: orderId={} items={}", orderId,
                    event.getItems() != null ? event.getItems().size() : 0);

            stockReservationService.processOrderCreated(event);

            log.info("order.created procesado exitosamente: orderId={}", orderId);

        } catch (InventoryNotFoundException e) {
            // No-retryable: el ítem de inventario no existe en BD (error de configuración/datos)
            metrics.incrementDlqMessages();
            log.error("Ítem de inventario no encontrado — enviando a DLQ: orderId={} error={}",
                    orderId, e.getMessage());
            throw new AmqpRejectAndDontRequeueException(e.getMessage(), e);

        } catch (IllegalArgumentException e) {
            // No-retryable: mensaje malformado/inválido
            metrics.incrementDlqMessages();
            log.error("Mensaje order.created inválido — enviando a DLQ: orderId={} error={}",
                    orderId, e.getMessage());
            throw new AmqpRejectAndDontRequeueException("Mensaje inválido: " + e.getMessage(), e);

        } catch (AmqpRejectAndDontRequeueException e) {
            metrics.incrementDlqMessages();
            throw e;

        } catch (Exception e) {
            // Retryable: lock timeout, DB transient error, OptimisticLockException, etc.
            // Se propaga para que el retry interceptor (StatelessRetryOperationsInterceptor)
            // aplique el backoff exponencial y eventualmente envíe a DLQ.
            metrics.incrementRetryCount();
            log.warn("Error retryable procesando order.created: orderId={} attempt=retry error={}",
                    orderId, e.getMessage());
            throw e;

        } finally {
            MDC.clear();
        }
    }

    private void validateEvent(OrderCreatedEvent event) {
        if (event.getOrderId() == null) {
            throw new IllegalArgumentException("orderId es obligatorio");
        }
        if (event.getItems() == null || event.getItems().isEmpty()) {
            throw new IllegalArgumentException("El pedido debe tener al menos un ítem");
        }
        event.getItems().forEach(item -> {
            if (item.getMenuItemId() == null) {
                throw new IllegalArgumentException("menuItemId es obligatorio en cada ítem");
            }
            if (item.getQuantity() == null || item.getQuantity() <= 0) {
                throw new IllegalArgumentException("quantity debe ser positivo en cada ítem");
            }
        });
    }
}
