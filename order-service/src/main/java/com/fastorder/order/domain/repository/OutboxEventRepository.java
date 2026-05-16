package com.fastorder.order.domain.repository;

import com.fastorder.order.domain.model.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Lee hasta {@code limit} eventos PENDING usando {@code FOR UPDATE SKIP LOCKED}.
     *
     * <h2>Cómo evita duplicados bajo múltiples réplicas</h2>
     * <pre>
     *   Pod A: SELECT ... FOR UPDATE SKIP LOCKED → obtiene rows 1-50, las bloquea
     *   Pod B: SELECT ... FOR UPDATE SKIP LOCKED → las rows 1-50 están bloqueadas,
     *           las salta y obtiene rows 51-100 (siguiente lote disponible)
     * </pre>
     *
     * <p>Resultado: dos pods NUNCA publican el mismo evento simultáneamente.
     * Si Pod A muere a mitad, PostgreSQL libera sus locks automáticamente y
     * Pod B los recoge en el siguiente ciclo (at-least-once: los eventos de A
     * siguen PENDING y se publican en el próximo poll).
     *
     * <p><b>Requisito:</b> este método debe llamarse dentro de una TX activa
     * (managed por {@code OutboxRelayHelper}). Sin TX, el lock se libera
     * inmediatamente tras el SELECT, anulando la protección.
     */
    @Query(value = """
            SELECT *
            FROM   outbox_events
            WHERE  status = 'PENDING'
            ORDER  BY created_at ASC
            LIMIT  :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> findPendingEventsForUpdate(@Param("limit") int limit);

    /** Usado por el gauge de Prometheus (OutboxRelayHelper.updatePendingGauge). */
    long countByStatus(String status);

    /**
     * Verifica si ya existe un outbox event para el aggregate con el tipo dado.
     * Idempotencia de escritura: si ORDER_CONFIRMED ya se escribió para este orderId,
     * el consumer que lo reintenta no debe escribirlo de nuevo.
     */
    @Query("""
            SELECT COUNT(e) > 0
            FROM   OutboxEvent e
            WHERE  e.aggregateId = :aggregateId
              AND  e.eventType   = :eventType
            """)
    boolean existsByAggregateIdAndEventType(
            @Param("aggregateId") UUID aggregateId,
            @Param("eventType")   String eventType);
}
