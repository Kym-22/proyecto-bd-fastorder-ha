package com.fastorder.inventory.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fastorder.inventory.application.event.OrderCreatedEvent;
import com.fastorder.inventory.application.event.OrderItemData;
import com.fastorder.inventory.domain.model.InventoryItem;
import com.fastorder.inventory.domain.model.OutboxEvent;
import com.fastorder.inventory.domain.repository.InventoryItemRepository;
import com.fastorder.inventory.domain.repository.OutboxEventRepository;
import com.fastorder.inventory.domain.repository.StockReservationRepository;
import com.fastorder.inventory.infrastructure.messaging.RabbitMQConstants;
import org.junit.jupiter.api.*;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Test de integración: PostgreSQL, RabbitMQ y Redis reales via Testcontainers.
 * Publica mensajes order.created y verifica el procesamiento end-to-end.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles("test")
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OrderCreatedConsumerIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("inventory_db")
                    .withUsername("inventory_user")
                    .withPassword("inventory_secret_2024");

    @Container
    static RabbitMQContainer rabbitmq =
            // Usa vhost "/" por defecto (guest/guest) — más simple para tests
            new RabbitMQContainer(DockerImageName.parse("rabbitmq:3.13-management-alpine"));

    @SuppressWarnings("resource")
    @Container
    static GenericContainer<?> redis =
            new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
                    .withExposedPorts(6379)
                    .withCommand("redis-server", "--requirepass", "redis_secret_2024");

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        // PostgreSQL
        registry.add("spring.datasource.url",      postgres::getJdbcUrl);
        registry.add("spring.datasource.username",  postgres::getUsername);
        registry.add("spring.datasource.password",  postgres::getPassword);

        // RabbitMQ — usa guest/guest con vhost "/" (simplificado para tests)
        registry.add("spring.rabbitmq.host",         rabbitmq::getHost);
        registry.add("spring.rabbitmq.port",         rabbitmq::getAmqpPort);
        registry.add("spring.rabbitmq.username",     () -> "guest");
        registry.add("spring.rabbitmq.password",     () -> "guest");
        registry.add("spring.rabbitmq.virtual-host", () -> "/");

        // Redis (leído por Redisson Spring Boot Starter via spring.data.redis.*)
        registry.add("spring.data.redis.host",     redis::getHost);
        registry.add("spring.data.redis.port",     () -> redis.getMappedPort(6379));
        registry.add("spring.data.redis.password", () -> "redis_secret_2024");
    }

    @Autowired private RabbitTemplate             rabbitTemplate;
    @Autowired private InventoryItemRepository    inventoryItemRepository;
    @Autowired private StockReservationRepository stockReservationRepository;
    @Autowired private OutboxEventRepository      outboxEventRepository;
    @Autowired private ObjectMapper               objectMapper;

    private UUID menuItemId;
    private UUID orderId;

    @BeforeEach
    void setUp() {
        menuItemId = UUID.randomUUID();
        orderId    = UUID.randomUUID();

        inventoryItemRepository.save(InventoryItem.builder()
                .menuItemId(menuItemId)
                .menuItemName("Pollo a la Plancha")
                .quantityAvailable(50)
                .quantityReserved(0)
                .lowStockThreshold(5)
                .unit("UNIT")
                .build());
    }

    @AfterEach
    void tearDown() {
        outboxEventRepository.deleteAll();
        stockReservationRepository.deleteAll();
        inventoryItemRepository.deleteAll();
    }

    @Test
    @org.junit.jupiter.api.Order(1)
    @DisplayName("order.created con stock suficiente → stock reservado y outbox event stock.reserved")
    void debeReservarStockYEscribirOutboxEvent() throws Exception {
        // Given
        OrderCreatedEvent event = buildEvent(orderId, menuItemId, 5);

        // When
        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE,
                RabbitMQConstants.RK_ORDER_CREATED,
                objectMapper.writeValueAsString(event));

        // Then — esperar a que el consumer procese (máx 15s)
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
            var reservations = stockReservationRepository.findByOrderId(orderId);
            assertThat(reservations).hasSize(1);
            assertThat(reservations.get(0).getStatus()).isEqualTo("RESERVED");
            assertThat(reservations.get(0).getQuantity()).isEqualTo(5);

            Optional<InventoryItem> item = inventoryItemRepository.findByMenuItemId(menuItemId);
            assertThat(item).isPresent();
            assertThat(item.get().getQuantityAvailable()).isEqualTo(45);
            assertThat(item.get().getQuantityReserved()).isEqualTo(5);

            List<OutboxEvent> events = outboxEventRepository.findAll();
            assertThat(events)
                    .filteredOn(e -> RabbitMQConstants.RK_STOCK_RESERVED.equals(e.getRoutingKey()))
                    .hasSize(1);
        });
    }

    @Test
    @org.junit.jupiter.api.Order(2)
    @DisplayName("order.created con stock insuficiente → stock.insufficient en outbox, sin reserva")
    void debeEscribirInsufficientCuandoNoHayStock() throws Exception {
        // Given
        OrderCreatedEvent event = buildEvent(orderId, menuItemId, 100); // más que los 50 disponibles

        // When
        rabbitTemplate.convertAndSend(
                RabbitMQConstants.EXCHANGE,
                RabbitMQConstants.RK_ORDER_CREATED,
                objectMapper.writeValueAsString(event));

        // Then
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(stockReservationRepository.findByOrderId(orderId)).isEmpty();

            Optional<InventoryItem> item = inventoryItemRepository.findByMenuItemId(menuItemId);
            assertThat(item.get().getQuantityAvailable()).isEqualTo(50); // sin cambios

            List<OutboxEvent> events = outboxEventRepository.findAll();
            assertThat(events)
                    .filteredOn(e -> RabbitMQConstants.RK_STOCK_INSUFFICIENT.equals(e.getRoutingKey()))
                    .hasSize(1);
        });
    }

    @Test
    @org.junit.jupiter.api.Order(3)
    @DisplayName("mismo order.created publicado dos veces → idempotente, solo 1 reserva y 1 outbox event")
    void debeIgnorarDuplicados() throws Exception {
        // Given — mismo payload, mismo orderId
        OrderCreatedEvent event = buildEvent(orderId, menuItemId, 2);
        String payload = objectMapper.writeValueAsString(event);

        // When — publicar dos veces
        rabbitTemplate.convertAndSend(RabbitMQConstants.EXCHANGE, RabbitMQConstants.RK_ORDER_CREATED, payload);
        Thread.sleep(200); // pequeña pausa para que el primero empiece a procesarse
        rabbitTemplate.convertAndSend(RabbitMQConstants.EXCHANGE, RabbitMQConstants.RK_ORDER_CREATED, payload);

        // Then — solo 1 reserva, 1 outbox event, stock decrementado una sola vez
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(stockReservationRepository.findByOrderId(orderId)).hasSize(1);
            assertThat(inventoryItemRepository.findByMenuItemId(menuItemId).get()
                    .getQuantityAvailable()).isEqualTo(48); // 50 - 2 (no 50 - 4)

            long reservedEvents = outboxEventRepository.findAll().stream()
                    .filter(e -> RabbitMQConstants.RK_STOCK_RESERVED.equals(e.getRoutingKey()))
                    .count();
            assertThat(reservedEvents).isEqualTo(1);
        });
    }

    // ─── Helper ───────────────────────────────────────────────────────────────

    private OrderCreatedEvent buildEvent(UUID orderId, UUID menuItemId, int quantity) {
        return OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(orderId)
                .customerId(UUID.randomUUID())
                .correlationId("int-test-correlation")
                .occurredAt(OffsetDateTime.now())
                .items(List.of(OrderItemData.builder()
                        .menuItemId(menuItemId)
                        .menuItemName("Pollo a la Plancha")
                        .quantity(quantity)
                        .unitPrice(BigDecimal.valueOf(12.50))
                        .build()))
                .build();
    }
}
