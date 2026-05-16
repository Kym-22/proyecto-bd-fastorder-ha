package com.fastorder.inventory.infrastructure.messaging.consumer;

import com.fastorder.inventory.application.event.OrderCancelledEvent;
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
 * Consumer de mensajes {@code order.cancelled} — compensación de la Saga.
 *
 * <p>Libera el stock reservado cuando un pedido es cancelado. Es idempotente:
 * si el pedido ya fue liberado previamente, retorna sin hacer cambios.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderCancelledConsumer {

    private final StockReservationService stockReservationService;
    private final MetricsService          metrics;

    @RabbitListener(
            queues           = RabbitMQConstants.QUEUE_ORDER_CANCELLED,
            containerFactory = "rabbitListenerContainerFactory"
    )
    public void onOrderCancelled(
            OrderCancelledEvent event,
            @Header(value = "X-Correlation-Id", required = false, defaultValue = "") String correlationId) {

        String orderId = event.getOrderId() != null ? event.getOrderId().toString() : "unknown";

        MDC.put("correlationId", correlationId.isBlank()
                ? (event.getCorrelationId() != null ? event.getCorrelationId() : "N/A")
                : correlationId);
        MDC.put("orderId",      orderId);
        MDC.put("eventId",      event.getEventId() != null ? event.getEventId().toString() : "N/A");
        MDC.put("consumerQueue", RabbitMQConstants.QUEUE_ORDER_CANCELLED);

        try {
            if (event.getOrderId() == null) {
                throw new AmqpRejectAndDontRequeueException("orderId es obligatorio en order.cancelled");
            }

            log.info("order.cancelled recibido: orderId={} reason={}", orderId, event.getReason());

            stockReservationService.processOrderCancelled(event);

            log.info("order.cancelled procesado (stock liberado): orderId={}", orderId);

        } catch (InventoryNotFoundException e) {
            metrics.incrementDlqMessages();
            log.error("Ítem de inventario no encontrado al cancelar — enviando a DLQ: " +
                      "orderId={} error={}", orderId, e.getMessage());
            throw new AmqpRejectAndDontRequeueException(e.getMessage(), e);

        } catch (AmqpRejectAndDontRequeueException e) {
            metrics.incrementDlqMessages();
            throw e;

        } catch (Exception e) {
            metrics.incrementRetryCount();
            log.warn("Error retryable procesando order.cancelled: orderId={} attempt=retry error={}",
                    orderId, e.getMessage());
            throw e;

        } finally {
            MDC.clear();
        }
    }
}
