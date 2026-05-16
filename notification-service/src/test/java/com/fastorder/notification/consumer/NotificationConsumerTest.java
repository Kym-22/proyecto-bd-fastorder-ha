package com.fastorder.notification.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fastorder.notification.application.service.NotificationService;
import com.fastorder.notification.infrastructure.messaging.consumer.NotificationConsumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.dao.DataIntegrityViolationException;

import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("NotificationConsumer — Unit Tests")
class NotificationConsumerTest {

    @Mock private NotificationService notificationService;

    private NotificationConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new NotificationConsumer(notificationService, new ObjectMapper());
    }

    private String payload(String orderId, String customerId) {
        String eid = UUID.randomUUID().toString();
        return String.format(
                "{\"eventId\":\"%s\",\"orderId\":\"%s\",\"customerId\":\"%s\"}",
                eid, orderId, customerId);
    }

    @Test
    @DisplayName("evento con orderId y customerId llama a notificationService.send")
    void eventoCompleto_llamaSend() {
        String orderId    = UUID.randomUUID().toString();
        String customerId = UUID.randomUUID().toString();

        assertThatNoException()
                .isThrownBy(() -> consumer.onAnyEvent(
                        payload(orderId, customerId), "order.confirmed", "corr-1"));

        verify(notificationService).send(any(), any(), eq("order.confirmed"), any(), any());
    }

    @Test
    @DisplayName("evento sin orderId se ignora sin llamar a send")
    void sinOrderId_ignorado() {
        String payload = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"customerId\":\"" + UUID.randomUUID() + "\"}";

        assertThatNoException()
                .isThrownBy(() -> consumer.onAnyEvent(payload, "stock.reserved", ""));

        verify(notificationService, never()).send(any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("evento sin customerId solo hace audit log, no llama a send")
    void sinCustomerId_soloAuditLog() {
        String payload = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"orderId\":\"" + UUID.randomUUID() + "\"}";

        assertThatNoException()
                .isThrownBy(() -> consumer.onAnyEvent(payload, "stock.reserved", ""));

        verify(notificationService, never()).send(any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("payload vacío lanza AmqpRejectAndDontRequeueException → DLQ")
    void payloadVacio_DLQ() {
        assertThatThrownBy(() -> consumer.onAnyEvent("", "order.created", ""))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("payload JSON inválido lanza AmqpRejectAndDontRequeueException → DLQ")
    void payloadInvalido_DLQ() {
        assertThatThrownBy(() -> consumer.onAnyEvent("no-es-json", "order.created", ""))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("DataIntegrityViolationException (clave duplicada) se silencia — ya procesado")
    void duplicadoDB_silenciado() {
        String orderId    = UUID.randomUUID().toString();
        String customerId = UUID.randomUUID().toString();

        doThrow(new DataIntegrityViolationException("uk_notification_idempotency"))
                .when(notificationService).send(any(), any(), any(), any(), any());

        assertThatNoException()
                .isThrownBy(() -> consumer.onAnyEvent(
                        payload(orderId, customerId), "order.confirmed", "corr-2"));
    }

    @Test
    @DisplayName("excepción genérica se propaga para retry (no va a DLQ)")
    void excepcionGenerica_retry() {
        String orderId    = UUID.randomUUID().toString();
        String customerId = UUID.randomUUID().toString();

        doThrow(new RuntimeException("DB transient"))
                .when(notificationService).send(any(), any(), any(), any(), any());

        assertThatThrownBy(() -> consumer.onAnyEvent(
                        payload(orderId, customerId), "order.confirmed", "corr-3"))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    @Test
    @DisplayName("routingKey desconocido genera contenido genérico sin lanzar excepción")
    void routingKeyDesconocido_contenidoGenerico() {
        String orderId    = UUID.randomUUID().toString();
        String customerId = UUID.randomUUID().toString();

        assertThatNoException()
                .isThrownBy(() -> consumer.onAnyEvent(
                        payload(orderId, customerId), "evento.desconocido", ""));

        verify(notificationService).send(any(), any(), eq("evento.desconocido"),
                any(), argThat(s -> s.contains("evento.desconocido")));
    }
}
