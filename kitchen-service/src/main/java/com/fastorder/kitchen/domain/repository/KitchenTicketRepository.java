package com.fastorder.kitchen.domain.repository;

import com.fastorder.kitchen.domain.model.KitchenTicket;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface KitchenTicketRepository extends JpaRepository<KitchenTicket, UUID> {

    Optional<KitchenTicket> findByOrderId(UUID orderId);

    boolean existsByOrderId(UUID orderId);

    // ─── Queries para la API / KitchenService ─────────────────────────────────

    @Query("SELECT t FROM KitchenTicket t WHERE t.status = 'IN_QUEUE' ORDER BY t.priority DESC, t.createdAt ASC")
    List<KitchenTicket> findInQueueOrderedByPriority();

    @Query("SELECT t FROM KitchenTicket t WHERE t.status = 'IN_PROGRESS' ORDER BY t.startedAt ASC")
    List<KitchenTicket> findInProgress();

    // ─── SKIP LOCKED queries para el TicketProgressionHelper ─────────────────

    /**
     * Selecciona hasta {@code limit} tickets IN_QUEUE con FOR UPDATE SKIP LOCKED.
     *
     * <p>Usa orden priority DESC, created_at ASC para respetar prioridad y FIFO.
     * El lock garantiza que dos instancias del kitchen-service no avancen el mismo
     * ticket simultáneamente — la segunda instancia salta las filas bloqueadas.
     *
     * <p><b>Requisito:</b> llamar dentro de una TX activa.
     */
    @Query(value = """
            SELECT *
            FROM   kitchen_tickets
            WHERE  status = 'IN_QUEUE'
            ORDER  BY priority DESC, created_at ASC
            LIMIT  :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<KitchenTicket> findInQueueForUpdateSkipLocked(@Param("limit") int limit);

    /**
     * Selecciona hasta {@code limit} tickets IN_PROGRESS cuyo {@code started_at}
     * es anterior a {@code threshold} — indica que llevan suficiente tiempo
     * en preparación y deben completarse.
     *
     * <p>FOR UPDATE SKIP LOCKED previene que dos réplicas completen el mismo ticket.
     *
     * <p><b>Requisito:</b> llamar dentro de una TX activa.
     */
    @Query(value = """
            SELECT *
            FROM   kitchen_tickets
            WHERE  status = 'IN_PROGRESS'
              AND  started_at <= :threshold
            ORDER  BY started_at ASC
            LIMIT  :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<KitchenTicket> findInProgressReadyToComplete(
            @Param("limit")     int limit,
            @Param("threshold") OffsetDateTime threshold);

    // ─── Contadores para gauges de Prometheus ─────────────────────────────────

    long countByStatus(String status);
}
