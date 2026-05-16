package com.fastorder.inventory.domain.repository;

import com.fastorder.inventory.domain.model.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Carga eventos PENDING con SELECT FOR UPDATE SKIP LOCKED.
     *
     * <p>SKIP LOCKED es clave para el escalamiento horizontal: si dos instancias
     * del inventory-service ejecutan el relay simultáneamente, cada una obtiene
     * un conjunto disjunto de eventos — sin duplicaciones, sin bloqueos.
     *
     * <p>Este query DEBE ejecutarse dentro de una TX activa (READ_COMMITTED mínimo)
     * para que el FOR UPDATE tenga efecto. El {@code OutboxRelayScheduler.fetchPendingWithLock()}
     * garantiza el contexto transaccional.
     */
    @Query(value = """
            SELECT * FROM outbox_events
            WHERE status = 'PENDING'
            ORDER BY created_at ASC
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> findPendingEventsForUpdate(@Param("limit") int limit);

    /**
     * Versión sin bloqueo para uso en tests o consultas de monitoreo.
     * No usar en el scheduler de producción con múltiples instancias.
     */
    @Query("SELECT e FROM OutboxEvent e WHERE e.status = 'PENDING' ORDER BY e.createdAt ASC LIMIT 50")
    List<OutboxEvent> findPendingEvents();

    /**
     * Detecta si ya se escribió un evento de salida para este aggregate con alguna routing key.
     * Usado para idempotencia del camino "stock.insufficient" (sin reservas en stock_reservations).
     */
    @Query("SELECT COUNT(e) > 0 FROM OutboxEvent e " +
           "WHERE e.aggregateId = :aggregateId AND e.routingKey IN :routingKeys")
    boolean existsByAggregateIdAndRoutingKeyIn(
            @Param("aggregateId") UUID aggregateId,
            @Param("routingKeys") List<String> routingKeys);

    /** Cuenta eventos pendientes — usado para la gauge de Prometheus. */
    long countByStatus(String status);
}
