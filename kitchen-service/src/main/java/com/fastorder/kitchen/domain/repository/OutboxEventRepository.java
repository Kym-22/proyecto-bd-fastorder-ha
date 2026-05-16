package com.fastorder.kitchen.domain.repository;

import com.fastorder.kitchen.domain.model.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Lee hasta {@code limit} eventos PENDING con {@code FOR UPDATE SKIP LOCKED}.
     *
     * <p>Garantiza que dos réplicas concurrentes del kitchen-service nunca publiquen
     * el mismo evento: Pod A bloquea filas 1-50, Pod B las omite (SKIP) y obtiene 51-100.
     *
     * <p><b>Requisito:</b> debe llamarse dentro de una TX activa. Sin TX el lock
     * se libera inmediatamente al acabar el SELECT, anulando la protección.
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

    /** Gauge de Prometheus — cuenta eventos PENDING. */
    long countByStatus(String status);

    /**
     * Idempotencia de escritura: verifica si ya se escribió un event type
     * para un aggregate dado. Previene duplicar outbox events ante redeliveries.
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
