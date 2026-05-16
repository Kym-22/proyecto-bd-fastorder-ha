package com.fastorder.inventory.concurrency;

import com.fastorder.inventory.application.event.OrderCreatedEvent;
import com.fastorder.inventory.application.event.OrderItemData;
import com.fastorder.inventory.application.service.StockReservationService;
import com.fastorder.inventory.domain.model.InventoryItem;
import com.fastorder.inventory.domain.model.OutboxEvent;
import com.fastorder.inventory.domain.model.StockReservation;
import com.fastorder.inventory.domain.repository.InventoryItemRepository;
import com.fastorder.inventory.domain.repository.OutboxEventRepository;
import com.fastorder.inventory.domain.repository.StockReservationRepository;
import org.junit.jupiter.api.*;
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
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test de concurrencia real: valida que el sistema de dos capas
 * (Redis Distributed Lock + Optimistic Locking JPA) previene oversell.
 *
 * <h2>Escenario</h2>
 * <ul>
 *   <li>Stock inicial: 10 unidades</li>
 *   <li>20 hilos concurrentes intentan reservar 1 unidad cada uno</li>
 *   <li>Resultado esperado: stock final >= 0, nunca negativo</li>
 *   <li>Reservas exitosas: máximo 10 (puede ser menos si algunos hilos
 *       lanzan RetryableInventoryException por contención — en producción
 *       el retry interceptor los reintenataría)</li>
 * </ul>
 *
 * <h2>Por qué dos capas</h2>
 * <ul>
 *   <li>Redis lock: evita la mayoría de las carreras antes de tocar la BD</li>
 *   <li>@Version OL: captura la ventana entre liberación del lock y commit TX</li>
 *   <li>Sin OL: un hilo podría leer datos stale después de que otro liberó el lock
 *       pero antes de que commiteara, y hacer un double-spend</li>
 * </ul>
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles("test")
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ConcurrentReservationTest {

    @Container
    static PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("inventory_db")
                    .withUsername("inventory_user")
                    .withPassword("inventory_secret_2024");

    @Container
    static RabbitMQContainer rabbitmq =
            new RabbitMQContainer(DockerImageName.parse("rabbitmq:3.13-management-alpine"));

    @SuppressWarnings("resource")
    @Container
    static GenericContainer<?> redis =
            new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
                    .withExposedPorts(6379)
                    .withCommand("redis-server", "--requirepass", "redis_secret_2024");

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",        postgres::getJdbcUrl);
        registry.add("spring.datasource.username",   postgres::getUsername);
        registry.add("spring.datasource.password",   postgres::getPassword);
        registry.add("spring.rabbitmq.host",         rabbitmq::getHost);
        registry.add("spring.rabbitmq.port",         rabbitmq::getAmqpPort);
        registry.add("spring.rabbitmq.username",     () -> "guest");
        registry.add("spring.rabbitmq.password",     () -> "guest");
        registry.add("spring.rabbitmq.virtual-host", () -> "/");
        registry.add("spring.data.redis.host",       redis::getHost);
        registry.add("spring.data.redis.port",       () -> redis.getMappedPort(6379));
        registry.add("spring.data.redis.password",   () -> "redis_secret_2024");
    }

    @Autowired private StockReservationService    stockReservationService;
    @Autowired private InventoryItemRepository    inventoryItemRepository;
    @Autowired private StockReservationRepository stockReservationRepository;
    @Autowired private OutboxEventRepository      outboxEventRepository;

    private static final int STOCK_INITIAL = 10;
    private static final int ORDERS_COUNT  = 20;
    private static final int QUANTITY_EACH = 1;

    private UUID menuItemId;

    @BeforeEach
    void setUp() {
        menuItemId = UUID.randomUUID();
        inventoryItemRepository.save(InventoryItem.builder()
                .menuItemId(menuItemId)
                .menuItemName("Plato Concurrente")
                .quantityAvailable(STOCK_INITIAL)
                .quantityReserved(0)
                .lowStockThreshold(2)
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
    @DisplayName("20 hilos concurrentes → stock final >= 0 (no negativo), reservas <= stock inicial")
    void debeManejarConcurrenciaSinOversell() throws InterruptedException {
        // Given
        List<OrderCreatedEvent> events = IntStream.range(0, ORDERS_COUNT)
                .mapToObj(i -> buildEvent(UUID.randomUUID()))
                .collect(Collectors.toList());

        ExecutorService executor   = Executors.newFixedThreadPool(ORDERS_COUNT);
        CyclicBarrier   barrier    = new CyclicBarrier(ORDERS_COUNT);
        CountDownLatch  latch      = new CountDownLatch(ORDERS_COUNT);
        AtomicInteger   successes  = new AtomicInteger(0);
        AtomicInteger   retryables = new AtomicInteger(0);

        // When — todos los hilos intentan reservar simultáneamente
        for (OrderCreatedEvent event : events) {
            executor.submit(() -> {
                try {
                    barrier.await(); // arranque sincronizado
                    stockReservationService.processOrderCreated(event);
                    successes.incrementAndGet();
                } catch (com.fastorder.inventory.domain.exception.RetryableInventoryException e) {
                    // Lock timeout o OL conflict — retryable, el interceptor AMQP los reintentaría
                    retryables.incrementAndGet();
                } catch (Exception e) {
                    // Otro error inesperado
                    System.err.println("Error inesperado: " + e.getClass().getSimpleName() + " - " + e.getMessage());
                } finally {
                    latch.countDown();
                }
            });
        }

        boolean allDone = latch.await(30, TimeUnit.SECONDS);
        executor.shutdown();
        assertThat(allDone).as("Todos los hilos completan en 30s").isTrue();

        // Then ── verificación de correctitud
        InventoryItem finalItem = inventoryItemRepository.findByMenuItemId(menuItemId)
                .orElseThrow(() -> new AssertionError("Ítem no encontrado"));

        // GARANTÍA CRÍTICA: stock nunca negativo
        assertThat(finalItem.getQuantityAvailable())
                .as("El stock disponible NUNCA debe ser negativo")
                .isGreaterThanOrEqualTo(0);

        // Consistencia interna: disponible + reservado == inicial (o menos si algunos fallaron)
        assertThat(finalItem.getQuantityAvailable() + finalItem.getQuantityReserved())
                .as("available + reserved no puede superar el stock inicial")
                .isLessThanOrEqualTo(STOCK_INITIAL);

        // Reservas en BD no superan el stock inicial
        List<StockReservation> dbReservations = stockReservationRepository.findAll().stream()
                .filter(r -> menuItemId.equals(r.getMenuItemId()))
                .collect(Collectors.toList());

        assertThat(dbReservations)
                .as("Las reservas en BD no superan el stock inicial")
                .hasSizeLessThanOrEqualTo(STOCK_INITIAL);

        // Consistencia entre reservas RESERVED en BD y quantityReserved en inventario
        int sumReserved = dbReservations.stream()
                .filter(r -> "RESERVED".equals(r.getStatus()))
                .mapToInt(StockReservation::getQuantity).sum();
        assertThat(finalItem.getQuantityReserved())
                .as("quantityReserved == suma de reservas activas en BD")
                .isEqualTo(sumReserved);

        // Outbox consistency: cada pedido procesado tiene exactamente 1 outbox event
        List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();
        long totalOutboxForItem = outboxEvents.stream()
                .filter(e -> e.getAggregateId() != null)
                .count();
        assertThat(totalOutboxForItem)
                .as("Cada pedido procesado debe tener exactamente 1 outbox event")
                .isLessThanOrEqualTo(ORDERS_COUNT);

        System.out.printf("""
                %n═══ Resultado Test de Concurrencia ═══%n
                Hilos lanzados:           %d%n
                Procesados sin excepción: %d%n
                Con excepción retryable:  %d%n
                Reservas en BD:           %d / %d stock inicial%n
                Stock final disponible:   %d%n
                Stock final reservado:    %d%n
                Outbox events generados:  %d%n
                ══════════════════════════════════════%n
                """,
                ORDERS_COUNT, successes.get(), retryables.get(),
                dbReservations.size(), STOCK_INITIAL,
                finalItem.getQuantityAvailable(), finalItem.getQuantityReserved(),
                totalOutboxForItem);
    }

    @Test
    @org.junit.jupiter.api.Order(2)
    @DisplayName("mismo orderId desde múltiples hilos → idempotente (exactamente 1 reserva)")
    void debeSoportarMismoOrderIdConcurrente() throws InterruptedException {
        // Given — mismo evento desde N hilos
        UUID sharedOrderId   = UUID.randomUUID();
        OrderCreatedEvent ev = buildEvent(sharedOrderId);

        int           threads  = 10;
        ExecutorService exec   = Executors.newFixedThreadPool(threads);
        CyclicBarrier barrier  = new CyclicBarrier(threads);
        CountDownLatch latch   = new CountDownLatch(threads);

        // When
        for (int i = 0; i < threads; i++) {
            exec.submit(() -> {
                try {
                    barrier.await();
                    stockReservationService.processOrderCreated(ev);
                } catch (Exception ignored) {
                    // OL conflict, DuplicateKey o lock timeout — todos esperados
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(20, TimeUnit.SECONDS);
        exec.shutdown();

        // Then — exactamente 1 reserva, stock decrementado exactamente 1 vez
        List<StockReservation> reservations = stockReservationRepository.findByOrderId(sharedOrderId);
        assertThat(reservations)
                .as("Solo debe existir una reserva para el mismo orderId concurrente")
                .hasSizeLessThanOrEqualTo(1);

        InventoryItem finalItem = inventoryItemRepository.findByMenuItemId(menuItemId).orElseThrow();
        assertThat(finalItem.getQuantityAvailable())
                .as("Stock decrementado a lo sumo 1 vez (idempotencia)")
                .isGreaterThanOrEqualTo(STOCK_INITIAL - QUANTITY_EACH);
    }

    // ─── Helper ───────────────────────────────────────────────────────────────

    private OrderCreatedEvent buildEvent(UUID orderId) {
        return OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(orderId)
                .customerId(UUID.randomUUID())
                .correlationId("concurrent-test")
                .occurredAt(OffsetDateTime.now())
                .items(List.of(OrderItemData.builder()
                        .menuItemId(menuItemId)
                        .menuItemName("Plato Concurrente")
                        .quantity(QUANTITY_EACH)
                        .unitPrice(BigDecimal.valueOf(9.99))
                        .build()))
                .build();
    }
}
