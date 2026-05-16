package com.fastorder.notification.infrastructure.messaging.consumer;

import com.fastorder.notification.application.service.NotificationService;
import com.fastorder.notification.infrastructure.messaging.RabbitMQConstants;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;

/**
 * Consumer wildcard que recibe TODOS los eventos del dominio FastOrder.
 *
 * <h2>Routing</h2>
 * La queue {@code notification-service.all-events} está enlazada con {@code #}
 * al exchange {@code fastorder.events}, por lo que recibe:
 * <ul>
 *   <li>{@code order.created}         — pedido recibido</li>
 *   <li>{@code order.confirmed}       — pedido confirmado (tiene customerId)</li>
 *   <li>{@code order.cancelled}       — pedido cancelado (tiene customerId)</li>
 *   <li>{@code stock.reserved}        — stock reservado (sin customerId)</li>
 *   <li>{@code stock.insufficient}    — stock insuficiente (sin customerId)</li>
 *   <li>{@code stock.released}        — stock liberado (sin customerId)</li>
 *   <li>{@code kitchen.ticket.created}— en preparación (tiene customerId si V3 aplicada)</li>
 *   <li>{@code order.ready}           — pedido listo (tiene customerId si V3 aplicada)</li>
 *   <li>{@code kitchen.rejected}      — rechazado por cocina (tiene customerId si V3 aplicada)</li>
 * </ul>
 *
 * <h2>Idempotencia</h2>
 * {@link NotificationService#send} verifica {@code idempotencyKey = eventId + ":LOG"}
 * antes de insertar. Si ya existe, retorna silenciosamente (idempotente).
 *
 * <h2>Estrategia por evento</h2>
 * Solo se persiste en DB si el evento contiene {@code orderId} y {@code customerId}.
 * Para el resto, se loguea el evento con fines de auditoría sin escribir en DB.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class NotificationConsumer {

    private final NotificationService notificationService;
    private final ObjectMapper        objectMapper;

    @RabbitListener(
            queues           = RabbitMQConstants.QUEUE_ALL_EVENTS,
            containerFactory = "rabbitListenerContainerFactory"
    )
    public void onAnyEvent(
            String rawPayload,
            @Header(value = "amqp_receivedRoutingKey", required = false, defaultValue = "") String routingKey,
            @Header(value = "X-Correlation-Id",        required = false, defaultValue = "") String correlationId) {

        MDC.put("routingKey",    routingKey);
        MDC.put("correlationId", correlationId);

        try {
            Map<String, Object> event = parsePayload(rawPayload);

            String eventId  = extractString(event, "eventId");
            String orderId  = extractString(event, "orderId");
            String customerId = extractString(event, "customerId");

            MDC.put("orderId",    orderId  != null ? orderId  : "N/A");
            MDC.put("eventId",    eventId  != null ? eventId  : "N/A");

            log.debug("Evento recibido: routingKey={} orderId={} customerId={}",
                    routingKey, orderId, customerId);

            if (orderId == null) {
                log.warn("Evento sin orderId ignorado: routingKey={}", routingKey);
                return;
            }

            if (customerId == null) {
                // Eventos de infraestructura (stock.*) sin customerId — solo audit log
                log.info("AUDIT [{}] orderId={}", routingKey, orderId);
                return;
            }

            String content  = buildContent(routingKey, event);
            String safeEventId = eventId != null ? eventId : UUID.randomUUID().toString();

            notificationService.send(
                    UUID.fromString(orderId),
                    UUID.fromString(customerId),
                    routingKey,
                    safeEventId,
                    content
            );

        } catch (AmqpRejectAndDontRequeueException e) {
            throw e;

        } catch (IllegalArgumentException e) {
            log.error("Payload inválido en evento [{}] — enviando a DLQ: {}", routingKey, e.getMessage());
            throw new AmqpRejectAndDontRequeueException("Payload inválido: " + e.getMessage(), e);

        } catch (org.springframework.dao.DataIntegrityViolationException e) {
            log.debug("Notificación duplicada (idempotencia DB): routingKey={}", routingKey);

        } catch (Exception e) {
            log.warn("Error procesando evento [{}] — será reintentado: {}", routingKey, e.getMessage());
            throw e;

        } finally {
            MDC.clear();
        }
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private Map<String, Object> parsePayload(String raw) {
        try {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Payload vacío");
            }
            // El outbox relay publica el payload como String JSON (text/plain).
            // Puede llegar como cadena con comillas extra si fue double-encoded.
            String cleaned = raw.trim();
            if (cleaned.startsWith("\"") && cleaned.endsWith("\"")) {
                cleaned = objectMapper.readValue(cleaned, String.class);
            }
            return objectMapper.readValue(cleaned, new TypeReference<Map<String, Object>>() {});
        } catch (Exception e) {
            throw new IllegalArgumentException("No se pudo parsear el payload: " + e.getMessage(), e);
        }
    }

    private String extractString(Map<String, Object> map, String key) {
        Object val = map.get(key);
        return val != null ? val.toString() : null;
    }

    private String buildContent(String routingKey, Map<String, Object> event) {
        return switch (routingKey) {
            case "order.created"          -> "Tu pedido ha sido recibido y está siendo procesado.";
            case "order.confirmed"        -> "¡Tu pedido ha sido confirmado!";
            case "order.cancelled"        -> buildCancelledContent(event);
            case "kitchen.ticket.created" -> "Tu pedido está siendo preparado en cocina.";
            case "order.ready"            -> "¡Tu pedido está listo para ser recogido!";
            case "kitchen.rejected"       -> buildRejectedContent(event);
            case "stock.reserved"         -> "Stock reservado para tu pedido.";
            case "stock.insufficient"     -> "No pudimos procesar tu pedido por falta de stock.";
            case "stock.released"         -> "Stock liberado para tu pedido cancelado.";
            default                       -> "Actualización de tu pedido: " + routingKey;
        };
    }

    private String buildCancelledContent(Map<String, Object> event) {
        String reason = extractString(event, "reason");
        return reason != null && !reason.isBlank()
                ? "Tu pedido ha sido cancelado. Razón: " + reason
                : "Tu pedido ha sido cancelado.";
    }

    private String buildRejectedContent(Map<String, Object> event) {
        String reason = extractString(event, "reason");
        return reason != null && !reason.isBlank()
                ? "Tu pedido fue rechazado por cocina. Razón: " + reason
                : "Tu pedido fue rechazado por cocina.";
    }
}
