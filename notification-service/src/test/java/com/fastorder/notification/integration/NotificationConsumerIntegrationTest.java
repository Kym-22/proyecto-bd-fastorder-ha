package com.fastorder.notification.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fastorder.notification.domain.model.Notification;
import com.fastorder.notification.domain.repository.NotificationRepository;
import com.fastorder.notification.infrastructure.messaging.RabbitMQConstants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Test de integración para NotificationConsumer.
 *
 * <p>Verifica que cuando se publican eventos de dominio al exchange {@code fastorder.events},
 * el consumer:
 * <ol>
 *   <li>Persiste una {@link Notification} en DB para eventos con orderId y customerId</li>
 *   <li>Ignora eventos sin customerId (audit-only — stock.*)</li>
 *   <li>Es idempotente: redelivery del mismo eventId no duplica la notificación</li>
 * </ol>
 *
 * <p>Usa Testcontainers para PostgreSQL y RabbitMQ reales.
 * RabbitMQ se configura con vhost {@code /} (guest/guest) para simplificar el setup del test.
 */
@SpringBootTest
@Testcontainers
@ActiveProfiles("test")
@DisplayName("NotificationConsumer — integration tests con Testcontainers")
class NotificationConsumerIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("notification_test")
            .withUsername("test")
            .withPassword("test");

    @Container
    static RabbitMQContainer rabbit = new RabbitMQContainer("rabbitmq:3.12-management-alpine")
            .withVhost("/")
            .withUser("guest", "guest");

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",      postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");

        registry.add("spring.rabbitmq.host",     rabbit::getHost);
        registry.add("spring.rabbitmq.port",     rabbit::getAmqpPort);
        registry.add("spring.rabbitmq.username", () -> "guest");
        registry.add("spring.rabbitmq.password", () -> "guest");
        registry.add("spring.rabbitmq.virtual-host", () -> "/");
    }

    @Autowired private RabbitTemplate          rabbitTemplate;
    @Autowired private NotificationRepository  notificationRepository;
    @Autowired private ObjectMapper            objectMapper;

    @BeforeEach
    void setUp() {
        notificationRepository.deleteAll();
    }

    // ─── Evento con orderId + customerId → persiste notificación ─────────────

    @Test
    @DisplayName("order.confirmed con customerId → persiste notificacion en DB")
    void orderConfirmed_withCustomerId_savesNotification() throws Exception {
        UUID orderId    = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        String eventId  = UUID.randomUUID().toString();

        String payload = objectMapper.writeValueAsString(
                buildPayload(eventId, orderId, customerId));

        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE,
                "order.confirmed",
                payload);

        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    List<Notification> notifications = notificationRepository.findByOrderIdOrderBySentAtDesc(orderId);
                    assertThat(notifications).hasSize(1);
                    Notification n = notifications.get(0);
                    assertThat(n.getOrderId()).isEqualTo(orderId);
                    assertThat(n.getCustomerId()).isEqualTo(customerId);
                    assertThat(n.getEventType()).isEqualTo("order.confirmed");
                    assertThat(n.getChannel()).isEqualTo("LOG");
                    assertThat(n.getIdempotencyKey()).isEqualTo(eventId + ":LOG");
                });
    }

    @Test
    @DisplayName("kitchen.ticket.created con customerId → persiste notificacion en DB")
    void kitchenTicketCreated_withCustomerId_savesNotification() throws Exception {
        UUID orderId    = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        String eventId  = UUID.randomUUID().toString();

        String payload = objectMapper.writeValueAsString(
                buildPayload(eventId, orderId, customerId));

        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE,
                "kitchen.ticket.created",
                payload);

        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    List<Notification> notifications = notificationRepository.findByOrderIdOrderBySentAtDesc(orderId);
                    assertThat(notifications).hasSize(1);
                    assertThat(notifications.get(0).getEventType()).isEqualTo("kitchen.ticket.created");
                    assertThat(notifications.get(0).getContent()).contains("preparaci");
                });
    }

    @Test
    @DisplayName("order.ready → persiste notificacion con mensaje de listo")
    void orderReady_withCustomerId_savesNotification() throws Exception {
        UUID orderId    = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        String eventId  = UUID.randomUUID().toString();

        String payload = objectMapper.writeValueAsString(
                buildPayload(eventId, orderId, customerId));

        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE,
                "order.ready",
                payload);

        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    List<Notification> notifications = notificationRepository.findByOrderIdOrderBySentAtDesc(orderId);
                    assertThat(notifications).hasSize(1);
                    assertThat(notifications.get(0).getContent()).contains("listo");
                });
    }

    // ─── Evento sin customerId → audit log, sin persistir ────────────────────

    @Test
    @DisplayName("stock.reserved sin customerId → NO persiste notificacion en DB")
    void stockReserved_withoutCustomerId_doesNotSave() throws Exception {
        UUID orderId = UUID.randomUUID();
        String eventId = UUID.randomUUID().toString();

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId", eventId);
        payload.put("orderId", orderId.toString());
        // sin customerId — evento de infraestructura

        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE,
                "stock.reserved",
                objectMapper.writeValueAsString(payload));

        // Esperar brevemente y verificar que no se guardó nada
        await().during(2, TimeUnit.SECONDS)
                .atMost(4, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    List<Notification> notifications = notificationRepository.findByOrderIdOrderBySentAtDesc(orderId);
                    assertThat(notifications).isEmpty();
                });
    }

    // ─── Idempotencia — redelivery no duplica ─────────────────────────────────

    @Test
    @DisplayName("mismo eventId publicado dos veces → solo UNA notificacion en DB")
    void duplicateEvent_idempotent_singleNotification() throws Exception {
        UUID orderId    = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        String eventId  = UUID.randomUUID().toString();

        String payload = objectMapper.writeValueAsString(
                buildPayload(eventId, orderId, customerId));

        // Publicar dos veces (simula redelivery AMQP)
        rabbitTemplate.convertAndSend(RabbitMQConstants.EXCHANGE, "order.confirmed", payload);
        rabbitTemplate.convertAndSend(RabbitMQConstants.EXCHANGE, "order.confirmed", payload);

        // Esperar al primer procesamiento
        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    assertThat(notificationRepository.findByOrderIdOrderBySentAtDesc(orderId))
                            .hasSize(1);
                });

        // Dar tiempo al segundo mensaje — debe descartarse silenciosamente
        await().during(2, TimeUnit.SECONDS)
                .atMost(4, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertThat(notificationRepository.findByOrderIdOrderBySentAtDesc(orderId))
                            .as("El duplicado debe ignorarse — idempotencia por idempotencyKey")
                            .hasSize(1);
                });
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private Map<String, Object> buildPayload(String eventId, UUID orderId, UUID customerId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId",    eventId);
        payload.put("orderId",    orderId.toString());
        payload.put("customerId", customerId.toString());
        payload.put("occurredAt", OffsetDateTime.now().toString());
        return payload;
    }
}
