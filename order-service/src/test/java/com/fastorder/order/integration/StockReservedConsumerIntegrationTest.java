package com.fastorder.order.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fastorder.order.domain.model.Order;
import com.fastorder.order.domain.model.OrderStatus;
import com.fastorder.order.domain.model.OutboxEvent;
import com.fastorder.order.domain.repository.OrderRepository;
import com.fastorder.order.domain.repository.OutboxEventRepository;
import com.fastorder.order.infrastructure.messaging.RabbitMQConstants;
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
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Test de integración end-to-end para StockReservedConsumer.
 *
 * <p>Verifica que cuando se publica un mensaje {@code stock.reserved} a RabbitMQ,
 * el consumer:
 * <ol>
 *   <li>Transiciona el pedido de PENDING → CONFIRMED</li>
 *   <li>Escribe un evento ORDER_CONFIRMED al outbox en la misma TX</li>
 *   <li>Es idempotente: un segundo mensaje idéntico no duplica el outbox</li>
 * </ol>
 *
 * <p>Usa Testcontainers para levantar PostgreSQL y RabbitMQ reales.
 * La prueba de idempotencia simula el redelivery de AMQP publicando el mismo
 * mensaje dos veces y verificando que solo hay un OutboxEvent.
 */
@SpringBootTest
@Testcontainers
@ActiveProfiles("test")
@DisplayName("StockReservedConsumer — integration test con Testcontainers")
class StockReservedConsumerIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("order_test")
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

        // Desactivar Redis en integration tests (no necesario para este flujo)
        registry.add("spring.data.redis.host", () -> "localhost");
        registry.add("spring.data.redis.port", () -> "6379");

        // Habilitar scheduling para que el outbox relay funcione
        registry.add("scheduling.enabled", () -> "true");
    }

    @Autowired private RabbitTemplate       rabbitTemplate;
    @Autowired private OrderRepository      orderRepository;
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private ObjectMapper         objectMapper;

    private UUID  orderId;
    private Order savedOrder;

    @BeforeEach
    void setUp() {
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();

        orderId = UUID.randomUUID();
        savedOrder = orderRepository.save(Order.builder()
                .id(orderId)
                .customerId(UUID.randomUUID())
                .status(OrderStatus.PENDING)
                .totalAmount(BigDecimal.valueOf(250.50))
                .currency("GTQ")
                .idempotencyKey("idem-" + orderId)
                .version(0L)
                .build());
    }

    @Test
    @DisplayName("stock.reserved → pedido CONFIRMED + outbox ORDER_CONFIRMED")
    void stockReserved_happyPath_confirmsOrderAndWritesOutbox() throws Exception {
        Map<String, Object> eventPayload = buildStockReservedPayload(orderId, "corr-001");

        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE,
                RabbitMQConstants.RK_STOCK_RESERVED,
                objectMapper.writeValueAsString(eventPayload));

        // Esperar hasta 10s a que el consumer procese el mensaje
        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    Order updated = orderRepository.findById(orderId).orElseThrow();
                    assertThat(updated.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
                });

        // Verificar que se escribió el outbox event
        long outboxCount = outboxEventRepository.findAll().stream()
                .filter(e -> "ORDER_CONFIRMED".equals(e.getEventType()))
                .filter(e -> orderId.equals(e.getAggregateId()))
                .count();
        assertThat(outboxCount).isEqualTo(1);
    }

    @Test
    @DisplayName("stock.reserved duplicado (at-least-once) → solo un outbox event (idempotencia)")
    void stockReserved_duplicateMessage_idempotent() throws Exception {
        String correlationId = "corr-dup-001";
        String payload       = objectMapper.writeValueAsString(
                buildStockReservedPayload(orderId, correlationId));

        // Publicar el mismo mensaje dos veces (simula redelivery AMQP)
        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE, RabbitMQConstants.RK_STOCK_RESERVED, payload);
        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE, RabbitMQConstants.RK_STOCK_RESERVED, payload);

        // Esperar al primer procesamiento
        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    Order updated = orderRepository.findById(orderId).orElseThrow();
                    assertThat(updated.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
                });

        // Dar tiempo al segundo mensaje para procesarse (debe descartarse)
        await().during(2, TimeUnit.SECONDS)
                .atMost(4, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    long outboxCount = outboxEventRepository.findAll().stream()
                            .filter(e -> "ORDER_CONFIRMED".equals(e.getEventType()))
                            .filter(e -> orderId.equals(e.getAggregateId()))
                            .count();
                    // Exactamente UN evento — el duplicado fue descartado
                    assertThat(outboxCount).isEqualTo(1);
                });
    }

    // ─── Helper ───────────────────────────────────────────────────────────────

    private Map<String, Object> buildStockReservedPayload(UUID orderId, String correlationId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId",       UUID.randomUUID().toString());
        payload.put("orderId",       orderId.toString());
        payload.put("correlationId", correlationId);
        payload.put("occurredAt",    OffsetDateTime.now().toString());
        payload.put("reservations",  java.util.List.of());
        return payload;
    }
}
