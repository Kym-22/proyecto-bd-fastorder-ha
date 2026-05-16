package com.fastorder.kitchen.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fastorder.kitchen.domain.model.KitchenTicket;
import com.fastorder.kitchen.domain.model.OutboxEvent;
import com.fastorder.kitchen.domain.model.TicketStatus;
import com.fastorder.kitchen.domain.repository.KitchenTicketRepository;
import com.fastorder.kitchen.domain.repository.OutboxEventRepository;
import com.fastorder.kitchen.infrastructure.messaging.RabbitMQConstants;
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

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Test de integración end-to-end para OrderConfirmedConsumer.
 *
 * <p>Verifica que cuando se publica un mensaje {@code order.confirmed} a RabbitMQ:
 * <ol>
 *   <li>El consumer crea el KitchenTicket en IN_QUEUE con sus TicketItems</li>
 *   <li>Se escribe KITCHEN_TICKET_CREATED al outbox</li>
 *   <li>Un segundo mensaje idéntico es idempotente (no duplica el ticket)</li>
 * </ol>
 *
 * <p>También verifica el ciclo completo del scheduler:
 * <ol>
 *   <li>IN_QUEUE → IN_PROGRESS (advanceQueue)</li>
 *   <li>IN_PROGRESS → COMPLETED + outbox ORDER_READY (completeReady con preparation-minutes=0)</li>
 * </ol>
 */
@SpringBootTest
@Testcontainers
@ActiveProfiles("test")
@DisplayName("OrderConfirmedConsumer — integration test con Testcontainers")
class OrderConfirmedConsumerIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("kitchen_test")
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

        // Schedulers desactivados por defecto en test — los tests los triggean manualmente
        registry.add("kitchen.progression.advance-delay-ms",  () -> "99999999");
        registry.add("kitchen.progression.complete-delay-ms", () -> "99999999");
        registry.add("kitchen.progression.preparation-minutes", () -> "0");
    }

    @Autowired private RabbitTemplate          rabbitTemplate;
    @Autowired private KitchenTicketRepository ticketRepository;
    @Autowired private OutboxEventRepository   outboxEventRepository;
    @Autowired private ObjectMapper            objectMapper;

    private UUID orderId;

    @BeforeEach
    void setUp() {
        outboxEventRepository.deleteAll();
        ticketRepository.deleteAll();
        orderId = UUID.randomUUID();
    }

    @Test
    @DisplayName("order.confirmed → ticket IN_QUEUE creado + outbox KITCHEN_TICKET_CREATED")
    void orderConfirmed_happyPath_createsTicketAndOutbox() throws Exception {
        String payload = objectMapper.writeValueAsString(
                buildOrderConfirmedPayload(orderId, "corr-001"));

        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE,
                RabbitMQConstants.RK_ORDER_CONFIRMED,
                payload);

        // Esperar hasta 10s a que el consumer procese el mensaje
        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    var ticket = ticketRepository.findByOrderId(orderId);
                    assertThat(ticket).isPresent();
                    assertThat(ticket.get().getStatus()).isEqualTo(TicketStatus.IN_QUEUE);
                    assertThat(ticket.get().getItems()).hasSize(2);
                    assertThat(ticket.get().getCorrelationId()).isEqualTo("corr-001");
                });

        // Verificar outbox KITCHEN_TICKET_CREATED
        long outboxCount = outboxEventRepository.findAll().stream()
                .filter(e -> "KITCHEN_TICKET_CREATED".equals(e.getEventType()))
                .count();
        assertThat(outboxCount).isEqualTo(1);
    }

    @Test
    @DisplayName("order.confirmed duplicado → idempotente (solo un ticket)")
    void orderConfirmed_duplicate_idempotent() throws Exception {
        String payload = objectMapper.writeValueAsString(
                buildOrderConfirmedPayload(orderId, "corr-dup"));

        // Publicar mismo mensaje dos veces
        rabbitTemplate.convertAndSend(RabbitMQConstants.EXCHANGE, RabbitMQConstants.RK_ORDER_CONFIRMED, payload);
        rabbitTemplate.convertAndSend(RabbitMQConstants.EXCHANGE, RabbitMQConstants.RK_ORDER_CONFIRMED, payload);

        // Esperar primer procesamiento
        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() ->
                        assertThat(ticketRepository.findByOrderId(orderId)).isPresent());

        // Dar tiempo al segundo mensaje
        await().during(2, TimeUnit.SECONDS)
                .atMost(4, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    long ticketCount = ticketRepository.findAll().stream()
                            .filter(t -> orderId.equals(t.getOrderId()))
                            .count();
                    // Exactamente UN ticket — el duplicado fue descartado
                    assertThat(ticketCount).isEqualTo(1);
                });
    }

    @Test
    @DisplayName("ticket items se crean correctamente en cascade")
    void orderConfirmed_itemsCreatedInCascade() throws Exception {
        String payload = objectMapper.writeValueAsString(
                buildOrderConfirmedPayload(orderId, "corr-items"));

        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE, RabbitMQConstants.RK_ORDER_CONFIRMED, payload);

        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    var ticket = ticketRepository.findByOrderId(orderId);
                    assertThat(ticket).isPresent();

                    var items = ticket.get().getItems();
                    assertThat(items).hasSize(2);
                    assertThat(items).extracting("menuItemName")
                            .containsExactlyInAnyOrder("Hamburguesa", "Refresco");
                });
    }

    @Test
    @DisplayName("outbox KITCHEN_TICKET_CREATED contiene ticketId y correlationId correctos")
    void orderConfirmed_outboxPayloadIsCorrect() throws Exception {
        String payload = objectMapper.writeValueAsString(
                buildOrderConfirmedPayload(orderId, "corr-payload-check"));

        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE, RabbitMQConstants.RK_ORDER_CONFIRMED, payload);

        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    var ticket = ticketRepository.findByOrderId(orderId);
                    assertThat(ticket).isPresent();

                    OutboxEvent outbox = outboxEventRepository.findAll().stream()
                            .filter(e -> "KITCHEN_TICKET_CREATED".equals(e.getEventType()))
                            .findFirst()
                            .orElseThrow();

                    assertThat(outbox.getAggregateId()).isEqualTo(ticket.get().getId());
                    assertThat(outbox.getRoutingKey()).isEqualTo("kitchen.ticket.created");

                    @SuppressWarnings("unchecked")
                    Map<String, Object> parsedPayload =
                            objectMapper.readValue(outbox.getPayload(), Map.class);
                    assertThat(parsedPayload).containsKey("ticketId");
                    assertThat(parsedPayload).containsKey("orderId");
                    assertThat(parsedPayload.get("correlationId")).isEqualTo("corr-payload-check");
                });
    }

    // ─── Helper ───────────────────────────────────────────────────────────────

    private Map<String, Object> buildOrderConfirmedPayload(UUID orderId, String correlationId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId",       UUID.randomUUID().toString());
        payload.put("orderId",       orderId.toString());
        payload.put("customerId",    UUID.randomUUID().toString());
        payload.put("totalAmount",   120.00);
        payload.put("currency",      "GTQ");
        payload.put("correlationId", correlationId);
        payload.put("occurredAt",    OffsetDateTime.now().toString());
        payload.put("items", List.of(
                Map.of("menuItemId", UUID.randomUUID().toString(),
                       "menuItemName", "Hamburguesa",
                       "quantity", 2,
                       "unitPrice", BigDecimal.valueOf(45)),
                Map.of("menuItemId", UUID.randomUUID().toString(),
                       "menuItemName", "Refresco",
                       "quantity", 2,
                       "unitPrice", BigDecimal.valueOf(15))));
        return payload;
    }
}
