package com.fastorder.inventory.application.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fastorder.inventory.application.event.*;
import com.fastorder.inventory.domain.exception.*;
import com.fastorder.inventory.domain.model.InventoryItem;
import com.fastorder.inventory.domain.model.OutboxEvent;
import com.fastorder.inventory.domain.model.StockReservation;
import com.fastorder.inventory.domain.repository.InventoryItemRepository;
import com.fastorder.inventory.domain.repository.OutboxEventRepository;
import com.fastorder.inventory.domain.repository.StockReservationRepository;
import com.fastorder.inventory.infrastructure.messaging.RabbitMQConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Componente auxiliar que concentra todas las operaciones de base de datos
 * dentro de los límites transaccionales correctos.
 *
 * <h2>Por qué existe esta clase separada</h2>
 * Spring implementa {@code @Transactional} mediante AOP proxy. Si un método
 * {@code @Transactional} llama a OTRO método {@code @Transactional} en la MISMA
 * clase, el proxy no intercepta la segunda llamada (self-invocation) y la
 * anotación es ignorada.
 *
 * <p>Separar las operaciones transaccionales en este componente permite que
 * {@link StockReservationService} — el orquestador — adquiera locks Redis
 * <b>fuera</b> de cualquier transacción (sin mantener conexiones DB ocupadas),
 * y luego delegue las operaciones de DB a este helper a través del proxy de Spring,
 * garantizando que la transacción se abre <b>solo cuando se necesita</b>.
 *
 * <h2>Flujo correcto de la transacción</h2>
 * <pre>
 *   StockReservationService.processOrderCreated()  [sin TX, sin conexión DB]
 *       │
 *       ├── isOrderAlreadyProcessed()  → TX READ-ONLY corta (< 10ms)
 *       │
 *       ├── acquireLocks()             → Redis, SIN conexión DB
 *       │
 *       ├── executeOrderCreated()      → ABRE TX REPEATABLE_READ
 *       │       │
 *       │       ├── check idempotencia (segunda verificación dentro de TX)
 *       │       ├── carga InventoryItems con @Version
 *       │       ├── verifica stock
 *       │       ├── escribe reservas + outbox event
 *       │       └── COMMIT ← TX cierra aquí
 *       │
 *       └── releaseLocks()             → Redis, DESPUÉS del commit
 * </pre>
 * Con este orden, los locks Redis se liberan <em>después</em> del commit,
 * eliminando la ventana de inconsistencia. El OL {@code @Version} sigue siendo
 * el backstop para escenarios excepcionales de crash.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class StockReservationTransactionHelper {

    private final InventoryItemRepository    inventoryItemRepository;
    private final StockReservationRepository stockReservationRepository;
    private final OutboxEventRepository      outboxEventRepository;
    private final ObjectMapper               objectMapper;

    // ─── Resultado de la ejecución ────────────────────────────────────────────

    public enum ReservationOutcome {
        STOCK_RESERVED,
        STOCK_INSUFFICIENT,
        ALREADY_PROCESSED
    }

    // ─── Consultas de solo lectura (cortas, no bloquean conexiones) ───────────

    /**
     * Pre-verificación rápida de idempotencia.
     *
     * <p>Isolation.READ_COMMITTED es suficiente: si el pedido fue procesado por
     * otra instancia, su TX ya commiteó y esta lectura lo verá.
     *
     * <p>PROPAGATION.SUPPORTS: si hay una TX activa la usa; si no, ejecuta
     * sin TX (ahorra overhead de apertura/cierre en el camino frío).
     */
    @Transactional(
            readOnly    = true,
            isolation   = Isolation.READ_COMMITTED,
            propagation = Propagation.SUPPORTS
    )
    public boolean isOrderAlreadyProcessed(UUID orderId) {
        if (!stockReservationRepository.findByOrderId(orderId).isEmpty()) {
            return true;
        }
        return outboxEventRepository.existsByAggregateIdAndRoutingKeyIn(
                orderId,
                List.of(RabbitMQConstants.RK_STOCK_INSUFFICIENT));
    }

    /**
     * Carga reservas activas (status=RESERVED) para un pedido.
     * Usa una TX de solo lectura corta para no mantener una conexión larga.
     */
    @Transactional(
            readOnly  = true,
            isolation = Isolation.READ_COMMITTED
    )
    public List<StockReservation> findActiveReservations(UUID orderId) {
        return stockReservationRepository.findByOrderId(orderId).stream()
                .filter(r -> "RESERVED".equals(r.getStatus()))
                .sorted(Comparator.comparing(StockReservation::getMenuItemId))
                .collect(Collectors.toList());
    }

    // ─── Operaciones de escritura (TX con isolation elevada) ──────────────────

    /**
     * Ejecuta la lógica de reserva dentro de una transacción REPEATABLE_READ.
     *
     * <h2>Por qué REPEATABLE_READ</h2>
     * Con READ_COMMITTED (el default de PostgreSQL), si leemos {@code quantityAvailable}
     * al inicio de la TX y otro proceso lo modifica antes de nuestro UPDATE,
     * nuestra segunda lectura vería el valor actualizado — rompiendo la lógica
     * de "check-all-then-reserve-all". REPEATABLE_READ garantiza que todas
     * las lecturas dentro de la TX ven el mismo snapshot.
     * El OL (@Version) captura las colisiones a nivel de UPDATE.
     *
     * <h2>Por qué timeout = 10</h2>
     * Los locks Redis ya se adquirieron antes de esta llamada. Si la TX dura
     * más de 10 segundos, algo está mal (query lenta, índice faltante). El
     * timeout libera la conexión y lanza excepción, que el retry interceptor
     * reintentará.
     *
     * @param event       evento procesado
     * @param sortedItems ítems ya ordenados por menuItemId (lock ordering)
     * @return outcome indicando el resultado del procesamiento
     */
    @Transactional(
            isolation   = Isolation.REPEATABLE_READ,
            rollbackFor = Exception.class,
            timeout     = 10    // segundos — libera conexión si la TX dura más de 10s
    )
    public ReservationOutcome executeOrderCreated(OrderCreatedEvent event,
                                                   List<OrderItemData> sortedItems) {
        UUID orderId = event.getOrderId();

        // Segunda verificación de idempotencia DENTRO de la TX (protección TOCTOU).
        // Necesaria porque entre el pre-check y la adquisición del lock, otra instancia
        // pudo haber procesado el mismo pedido.
        if (!stockReservationRepository.findByOrderId(orderId).isEmpty()) {
            log.debug("executeOrderCreated: orderId={} — idempotency (TOCTOU) check inside TX", orderId);
            return ReservationOutcome.ALREADY_PROCESSED;
        }

        // Cargar todos los InventoryItems con @Version (OPTIMISTIC LOCK)
        List<InventoryItem> loadedItems       = new ArrayList<>();
        List<StockInsufficientEvent.InsufficientDetail> insufficient = new ArrayList<>();

        for (OrderItemData item : sortedItems) {
            InventoryItem inv = inventoryItemRepository
                    .findByMenuItemIdForUpdate(item.getMenuItemId())
                    .orElseThrow(() -> new InventoryNotFoundException(item.getMenuItemId()));

            loadedItems.add(inv);

            if (!inv.hasEnoughStock(item.getQuantity())) {
                insufficient.add(StockInsufficientEvent.InsufficientDetail.builder()
                        .menuItemId(item.getMenuItemId())
                        .menuItemName(inv.getMenuItemName())
                        .quantityRequired(item.getQuantity())
                        .quantityAvailable(inv.getQuantityAvailable())
                        .build());
            }
        }

        if (insufficient.isEmpty()) {
            // ── Camino feliz: reservar todos los ítems ────────────────────────
            List<StockReservedEvent.ReservationDetail> details = new ArrayList<>();
            List<StockReservation> toSave = new ArrayList<>();

            for (int i = 0; i < sortedItems.size(); i++) {
                OrderItemData item    = sortedItems.get(i);
                InventoryItem invItem = loadedItems.get(i);

                invItem.reserve(item.getQuantity());

                toSave.add(StockReservation.builder()
                        .orderId(orderId)
                        .menuItemId(item.getMenuItemId())
                        .quantity(item.getQuantity())
                        .status("RESERVED")
                        .build());

                details.add(StockReservedEvent.ReservationDetail.builder()
                        .menuItemId(item.getMenuItemId())
                        .menuItemName(invItem.getMenuItemName())
                        .quantityReserved(item.getQuantity())
                        .quantityRemainingAfter(invItem.getQuantityAvailable())
                        .build());
            }

            // Batch save — Hibernate genera N UPDATEs + N INSERTs en un solo round-trip
            inventoryItemRepository.saveAll(loadedItems);
            stockReservationRepository.saveAll(toSave);

            saveOutboxEvent("StockReservation", orderId, "StockReservedEvent",
                    RabbitMQConstants.RK_STOCK_RESERVED,
                    StockReservedEvent.builder()
                            .eventId(UUID.randomUUID())
                            .orderId(orderId)
                            .reservations(details)
                            .occurredAt(OffsetDateTime.now())
                            .correlationId(event.getCorrelationId())
                            .build());

            return ReservationOutcome.STOCK_RESERVED;

        } else {
            // ── Stock insuficiente: NO reservar nada ──────────────────────────
            saveOutboxEvent("StockReservation", orderId, "StockInsufficientEvent",
                    RabbitMQConstants.RK_STOCK_INSUFFICIENT,
                    StockInsufficientEvent.builder()
                            .eventId(UUID.randomUUID())
                            .orderId(orderId)
                            .insufficientItems(insufficient)
                            .occurredAt(OffsetDateTime.now())
                            .correlationId(event.getCorrelationId())
                            .build());

            return ReservationOutcome.STOCK_INSUFFICIENT;
        }
    }

    /**
     * Libera el stock reservado en una TX REPEATABLE_READ con timeout de 10s.
     * Idempotente: si las reservas ya están liberadas, retorna sin hacer nada.
     */
    @Transactional(
            isolation   = Isolation.REPEATABLE_READ,
            rollbackFor = Exception.class,
            timeout     = 10
    )
    public boolean executeOrderCancelled(OrderCancelledEvent event,
                                          List<StockReservation> activeReservations) {
        if (activeReservations.isEmpty()) {
            return false;
        }

        List<InventoryItem> toUpdateInv   = new ArrayList<>();
        List<StockReservation> toUpdateRes = new ArrayList<>();
        List<StockReleasedEvent.ReleasedDetail> details = new ArrayList<>();

        for (StockReservation reservation : activeReservations) {
            InventoryItem inv = inventoryItemRepository
                    .findByMenuItemIdForUpdate(reservation.getMenuItemId())
                    .orElseThrow(() -> new InventoryNotFoundException(reservation.getMenuItemId()));

            inv.releaseReservation(reservation.getQuantity());
            toUpdateInv.add(inv);

            reservation.setStatus("RELEASED");
            toUpdateRes.add(reservation);

            details.add(StockReleasedEvent.ReleasedDetail.builder()
                    .menuItemId(reservation.getMenuItemId())
                    .quantityReleased(reservation.getQuantity())
                    .build());
        }

        // Batch updates
        inventoryItemRepository.saveAll(toUpdateInv);
        stockReservationRepository.saveAll(toUpdateRes);

        saveOutboxEvent("StockReservation", event.getOrderId(), "StockReleasedEvent",
                RabbitMQConstants.RK_STOCK_RELEASED,
                StockReleasedEvent.builder()
                        .eventId(UUID.randomUUID())
                        .orderId(event.getOrderId())
                        .cancellationReason(event.getReason())
                        .releasedItems(details)
                        .occurredAt(OffsetDateTime.now())
                        .correlationId(event.getCorrelationId())
                        .build());

        return true;
    }

    // ─── Helper interno ───────────────────────────────────────────────────────

    private void saveOutboxEvent(String aggregateType, UUID aggregateId,
                                  String eventType, String routingKey, Object payload) {
        try {
            outboxEventRepository.save(OutboxEvent.builder()
                    .aggregateType(aggregateType)
                    .aggregateId(aggregateId)
                    .eventType(eventType)
                    .routingKey(routingKey)
                    .payload(objectMapper.writeValueAsString(payload))
                    .status("PENDING")
                    .retryCount(0)
                    .build());
        } catch (JsonProcessingException e) {
            throw new RetryableInventoryException("Error serializando outbox event " + eventType, e);
        }
    }
}
