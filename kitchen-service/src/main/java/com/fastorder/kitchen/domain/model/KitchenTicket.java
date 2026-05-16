package com.fastorder.kitchen.domain.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Ticket de cocina — núcleo del dominio de kitchen-service.
 *
 * <h2>Idempotencia</h2>
 * {@code UNIQUE (order_id)} garantiza que cada pedido genere como máximo un ticket.
 * Si {@code order.confirmed} llega dos veces, el segundo INSERT falla con
 * {@code DataIntegrityViolationException} (constraint violation) → el consumer
 * lo captura y hace ACK sin procesar (idempotencia a nivel de DB).
 *
 * <h2>Optimistic Locking</h2>
 * {@code @Version} previene actualizaciones concurrentes perdidas cuando múltiples
 * instancias del kitchen-service intentan transicionar el mismo ticket simultáneamente.
 * La instancia que pierde recibe {@code OptimisticLockingFailureException} → retryable.
 *
 * <h2>State machine</h2>
 * {@code transitionTo()} delega en {@link TicketStatus#canTransitionTo(TicketStatus)}
 * para rechazar transiciones inválidas en tiempo de ejecución.
 */
@Entity
@Table(name = "kitchen_tickets", indexes = {
        @Index(name = "idx_kitchen_tickets_status",     columnList = "status"),
        @Index(name = "idx_kitchen_tickets_created_at", columnList = "created_at"),
        @Index(name = "idx_kitchen_tickets_status_created", columnList = "status, created_at"),
        @Index(name = "idx_kitchen_tickets_status_started", columnList = "status, started_at")
}, uniqueConstraints = {
        @UniqueConstraint(name = "uk_kitchen_ticket_order", columnNames = "order_id")
})
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class KitchenTicket {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(columnDefinition = "uuid", updatable = false, nullable = false)
    private UUID id;

    @Column(name = "order_id", nullable = false, unique = true, columnDefinition = "uuid")
    private UUID orderId;

    @Column(name = "customer_id", columnDefinition = "uuid")
    private UUID customerId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    @Builder.Default
    private TicketStatus status = TicketStatus.IN_QUEUE;

    @Column(nullable = false)
    @Builder.Default
    private Integer priority = 5;

    @Column(columnDefinition = "text")
    private String notes;

    @Column(name = "correlation_id", length = 255)
    private String correlationId;

    @Version
    @Column(nullable = false)
    private Long version;

    @CreationTimestamp
    @Column(name = "created_at", updatable = false, nullable = false, columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", nullable = false, columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime updatedAt;

    @Column(name = "started_at", columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime startedAt;

    @Column(name = "completed_at", columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime completedAt;

    @OneToMany(mappedBy = "ticket", cascade = CascadeType.ALL, orphanRemoval = true)
    @Builder.Default
    private List<TicketItem> items = new ArrayList<>();

    /**
     * Transición de estado con validación de la máquina de estados.
     *
     * @throws IllegalStateException si la transición no es válida según {@link TicketStatus}
     */
    public void transitionTo(TicketStatus newStatus) {
        if (!this.status.canTransitionTo(newStatus)) {
            throw new IllegalStateException(
                    String.format("Transición inválida: %s → %s (ticketId=%s, orderId=%s)",
                            this.status, newStatus, this.id, this.orderId));
        }
        this.status = newStatus;
    }
}
