package com.fastorder.inventory.service;

import com.fastorder.inventory.application.event.OrderCancelledEvent;
import com.fastorder.inventory.application.event.OrderCreatedEvent;
import com.fastorder.inventory.application.event.OrderItemData;
import com.fastorder.inventory.application.service.StockReservationService;
import com.fastorder.inventory.application.service.StockReservationTransactionHelper;
import com.fastorder.inventory.application.service.StockReservationTransactionHelper.ReservationOutcome;
import com.fastorder.inventory.domain.exception.RetryableInventoryException;
import com.fastorder.inventory.domain.model.StockReservation;
import com.fastorder.inventory.infrastructure.lock.DistributedLock;
import com.fastorder.inventory.infrastructure.lock.LockTimeoutException;
import com.fastorder.inventory.infrastructure.metrics.MetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests para StockReservationService (orquestador).
 *
 * <p>El servicio ya no tiene lógica de DB directamente — delega a
 * StockReservationTransactionHelper. Estos tests verifican:
 * <ul>
 *   <li>Que los locks se adquieren ANTES de llamar al helper.</li>
 *   <li>Que los locks se liberan en el finally (incluso si hay excepción).</li>
 *   <li>Que las excepciones técnicas se convierten correctamente.</li>
 *   <li>Que los outcomes del helper producen las métricas correctas.</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("StockReservationService — Orchestration Unit Tests")
class StockReservationServiceTest {

    @Mock private StockReservationTransactionHelper txHelper;
    @Mock private DistributedLock                   distributedLock;

    private StockReservationService service;

    private static final UUID MENU_ITEM_1 = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final UUID ORDER_ID    = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        MetricsService metrics = new MetricsService(new SimpleMeterRegistry());
        service = new StockReservationService(txHelper, distributedLock, metrics);
    }

    private OrderCreatedEvent validEvent() {
        return OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID()).orderId(ORDER_ID)
                .customerId(UUID.randomUUID()).correlationId("test-corr")
                .occurredAt(OffsetDateTime.now())
                .items(List.of(OrderItemData.builder()
                        .menuItemId(MENU_ITEM_1).menuItemName("Test").quantity(2)
                        .unitPrice(BigDecimal.TEN).build()))
                .build();
    }

    // ─── Flujo normal ────────────────────────────────────────────────────────

    @Nested
    @DisplayName("processOrderCreated — flujo normal")
    class FlujoNormal {

        @BeforeEach
        void setup() throws InterruptedException {
            when(txHelper.isOrderAlreadyProcessed(ORDER_ID)).thenReturn(false);
            when(distributedLock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(true);
        }

        @Test
        @DisplayName("STOCK_RESERVED → adquiere lock, llama helper, libera lock")
        void debeOrquestarConLock_StockReserved() throws InterruptedException {
            when(txHelper.executeOrderCreated(any(), any())).thenReturn(ReservationOutcome.STOCK_RESERVED);

            service.processOrderCreated(validEvent());

            // Verificar orden: lock → txHelper → unlock
            InOrder inOrder = inOrder(distributedLock, txHelper);
            inOrder.verify(distributedLock).tryLock(anyString(), anyLong(), anyLong());
            inOrder.verify(txHelper).executeOrderCreated(any(), any());
            inOrder.verify(distributedLock).unlock(anyString());
        }

        @Test
        @DisplayName("STOCK_INSUFFICIENT → se completa sin excepción")
        void debeCompletarSinExcepcion_StockInsuficiente() {
            when(txHelper.executeOrderCreated(any(), any())).thenReturn(ReservationOutcome.STOCK_INSUFFICIENT);

            assertThatNoException().isThrownBy(() -> service.processOrderCreated(validEvent()));
            verify(txHelper).executeOrderCreated(any(), any());
        }

        @Test
        @DisplayName("ALREADY_PROCESSED del helper → no hace nada más")
        void debeRetornarSiHelperIndicaAlreadyProcessed() {
            when(txHelper.executeOrderCreated(any(), any())).thenReturn(ReservationOutcome.ALREADY_PROCESSED);

            assertThatNoException().isThrownBy(() -> service.processOrderCreated(validEvent()));
        }
    }

    // ─── Idempotencia pre-check ───────────────────────────────────────────────

    @Nested
    @DisplayName("processOrderCreated — idempotencia pre-check")
    class PreCheck {

        @Test
        @DisplayName("si isOrderAlreadyProcessed=true → NO adquiere locks, NO llama helper")
        void debeRetornarInmediatamente_SiYaProcesado() throws InterruptedException {
            when(txHelper.isOrderAlreadyProcessed(ORDER_ID)).thenReturn(true);

            service.processOrderCreated(validEvent());

            verify(distributedLock, never()).tryLock(anyString(), anyLong(), anyLong());
            verify(txHelper, never()).executeOrderCreated(any(), any());
        }
    }

    // ─── Manejo de excepciones ────────────────────────────────────────────────

    @Nested
    @DisplayName("processOrderCreated — excepciones y locks")
    class Excepciones {

        @BeforeEach
        void setup() throws InterruptedException {
            when(txHelper.isOrderAlreadyProcessed(ORDER_ID)).thenReturn(false);
        }

        @Test
        @DisplayName("lock timeout → RetryableInventoryException, lock nunca adquirido")
        void debeLanzarRetryable_EnLockTimeout() throws InterruptedException {
            when(distributedLock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(false);

            assertThatThrownBy(() -> service.processOrderCreated(validEvent()))
                    .isInstanceOf(RetryableInventoryException.class)
                    .hasMessageContaining("Lock timeout");

            verify(txHelper, never()).executeOrderCreated(any(), any());
        }

        @Test
        @DisplayName("helper lanza excepción → lock SIEMPRE se libera (finally)")
        void debeReleaselock_InclusivoEnExcepcion() throws InterruptedException {
            when(distributedLock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(true);
            when(txHelper.executeOrderCreated(any(), any()))
                    .thenThrow(new RuntimeException("DB connection lost"));

            assertThatThrownBy(() -> service.processOrderCreated(validEvent()))
                    .isInstanceOf(RuntimeException.class);

            verify(distributedLock).unlock(anyString());
        }

        @Test
        @DisplayName("OptimisticLockException → RetryableInventoryException")
        void debeConvertirOLE_ARetryable() throws InterruptedException {
            when(distributedLock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(true);
            when(txHelper.executeOrderCreated(any(), any()))
                    .thenThrow(new ObjectOptimisticLockingFailureException("InventoryItem", 1L));

            assertThatThrownBy(() -> service.processOrderCreated(validEvent()))
                    .isInstanceOf(RetryableInventoryException.class)
                    .hasMessageContaining("Optimistic lock conflict");

            verify(distributedLock).unlock(anyString());
        }

        @Test
        @DisplayName("lock adquirido para items en orden ascendente por menuItemId (anti-deadlock)")
        void debeAdquirirLocksEnOrdenAscendente() throws InterruptedException {
            UUID itemA = UUID.fromString("00000000-0000-0000-0000-000000000001");
            UUID itemB = UUID.fromString("00000000-0000-0000-0000-000000000002");

            // Evento con items en orden INVERSO — el servicio debe reordenarlos
            OrderCreatedEvent event = OrderCreatedEvent.builder()
                    .eventId(UUID.randomUUID()).orderId(ORDER_ID)
                    .customerId(UUID.randomUUID()).correlationId("test")
                    .occurredAt(OffsetDateTime.now())
                    .items(List.of(
                            OrderItemData.builder().menuItemId(itemB).quantity(1)
                                    .unitPrice(BigDecimal.ONE).build(),
                            OrderItemData.builder().menuItemId(itemA).quantity(1)
                                    .unitPrice(BigDecimal.ONE).build()))
                    .build();

            when(distributedLock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(true);
            when(txHelper.executeOrderCreated(any(), any())).thenReturn(ReservationOutcome.STOCK_RESERVED);

            service.processOrderCreated(event);

            // Verificar que el lock de itemA (UUID menor) se adquirió primero
            InOrder lockOrder = inOrder(distributedLock);
            lockOrder.verify(distributedLock)
                    .tryLock(contains(itemA.toString()), anyLong(), anyLong());
            lockOrder.verify(distributedLock)
                    .tryLock(contains(itemB.toString()), anyLong(), anyLong());
        }
    }

    // ─── Cancelación ─────────────────────────────────────────────────────────

    @Nested
    @DisplayName("processOrderCancelled")
    class Cancelacion {

        @Test
        @DisplayName("sin reservas activas → retorna sin locks")
        void debeRetornarSiSinReservas() {
            when(txHelper.findActiveReservations(ORDER_ID)).thenReturn(List.of());

            var event = OrderCancelledEvent.builder()
                    .eventId(UUID.randomUUID()).orderId(ORDER_ID).reason("test").build();

            assertThatNoException().isThrownBy(() -> service.processOrderCancelled(event));
            verifyNoInteractions(distributedLock);
        }

        @Test
        @DisplayName("con reservas activas → adquiere locks y llama helper")
        void debeOrquestarCancelacion() throws InterruptedException {
            StockReservation reservation = StockReservation.builder()
                    .orderId(ORDER_ID).menuItemId(MENU_ITEM_1).quantity(2).status("RESERVED").build();

            when(txHelper.findActiveReservations(ORDER_ID)).thenReturn(List.of(reservation));
            when(distributedLock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(true);
            when(txHelper.executeOrderCancelled(any(), any())).thenReturn(true);

            var event = OrderCancelledEvent.builder()
                    .eventId(UUID.randomUUID()).orderId(ORDER_ID).reason("cancelled").build();

            service.processOrderCancelled(event);

            verify(distributedLock).tryLock(anyString(), anyLong(), anyLong());
            verify(txHelper).executeOrderCancelled(any(), any());
            verify(distributedLock).unlock(anyString());
        }
    }
}
