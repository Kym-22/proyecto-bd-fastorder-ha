package com.fastorder.notification.service;

import com.fastorder.notification.application.service.NotificationService;
import com.fastorder.notification.domain.model.Notification;
import com.fastorder.notification.domain.repository.NotificationRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("NotificationService — Unit Tests")
class NotificationServiceTest {

    @Mock private NotificationRepository notificationRepository;
    @InjectMocks private NotificationService notificationService;

    private UUID orderId;
    private UUID customerId;
    private String eventId;

    @BeforeEach
    void setUp() {
        orderId    = UUID.randomUUID();
        customerId = UUID.randomUUID();
        eventId    = UUID.randomUUID().toString();
    }

    @Test
    @DisplayName("send guarda notificación con idempotencyKey correcta")
    void send_guardaNotificacion() {
        when(notificationRepository.existsByIdempotencyKey(eventId + ":LOG")).thenReturn(false);
        when(notificationRepository.save(any(Notification.class))).thenAnswer(inv -> inv.getArgument(0));

        notificationService.send(orderId, customerId, "order.confirmed", eventId, "¡Pedido confirmado!");

        ArgumentCaptor<Notification> captor = ArgumentCaptor.forClass(Notification.class);
        verify(notificationRepository).save(captor.capture());

        Notification saved = captor.getValue();
        assertThat(saved.getIdempotencyKey()).isEqualTo(eventId + ":LOG");
        assertThat(saved.getOrderId()).isEqualTo(orderId);
        assertThat(saved.getCustomerId()).isEqualTo(customerId);
        assertThat(saved.getEventType()).isEqualTo("order.confirmed");
        assertThat(saved.getChannel()).isEqualTo("LOG");
        assertThat(saved.getContent()).isEqualTo("¡Pedido confirmado!");
    }

    @Test
    @DisplayName("send duplicado (idempotencyKey ya existe) no guarda ni lanza excepción")
    void send_duplicadoIgnorado() {
        when(notificationRepository.existsByIdempotencyKey(eventId + ":LOG")).thenReturn(true);

        assertThatNoException()
                .isThrownBy(() -> notificationService.send(
                        orderId, customerId, "order.confirmed", eventId, "¡Pedido confirmado!"));

        verify(notificationRepository, never()).save(any());
    }

    @Test
    @DisplayName("send distintos eventIds generan entradas separadas")
    void send_eventIdsDistintos() {
        String eventId2 = UUID.randomUUID().toString();

        when(notificationRepository.existsByIdempotencyKey(eventId + ":LOG")).thenReturn(false);
        when(notificationRepository.existsByIdempotencyKey(eventId2 + ":LOG")).thenReturn(false);
        when(notificationRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        notificationService.send(orderId, customerId, "order.created", eventId, "Recibido");
        notificationService.send(orderId, customerId, "order.confirmed", eventId2, "Confirmado");

        verify(notificationRepository, times(2)).save(any());
    }

    @Test
    @DisplayName("findByOrderId delega en repositorio")
    void findByOrderId_delegaEnRepositorio() {
        Notification n = buildNotification();
        when(notificationRepository.findByOrderIdOrderBySentAtDesc(orderId)).thenReturn(List.of(n));

        List<Notification> result = notificationService.findByOrderId(orderId);

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getOrderId()).isEqualTo(orderId);
    }

    @Test
    @DisplayName("findByCustomerId delega en repositorio")
    void findByCustomerId_delegaEnRepositorio() {
        Notification n = buildNotification();
        when(notificationRepository.findByCustomerIdOrderBySentAtDesc(customerId)).thenReturn(List.of(n));

        List<Notification> result = notificationService.findByCustomerId(customerId);

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getCustomerId()).isEqualTo(customerId);
    }

    @Test
    @DisplayName("findByOrderId sin resultados devuelve lista vacía")
    void findByOrderId_sinResultados() {
        when(notificationRepository.findByOrderIdOrderBySentAtDesc(orderId)).thenReturn(List.of());

        assertThat(notificationService.findByOrderId(orderId)).isEmpty();
    }

    private Notification buildNotification() {
        return Notification.builder()
                .id(UUID.randomUUID())
                .idempotencyKey(eventId + ":LOG")
                .orderId(orderId)
                .customerId(customerId)
                .eventType("order.confirmed")
                .channel("LOG")
                .content("¡Pedido confirmado!")
                .status("SENT")
                .sentAt(OffsetDateTime.now())
                .build();
    }
}
