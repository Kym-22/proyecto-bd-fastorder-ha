package com.fastorder.order.domain.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Tabla de outbox para garantizar publicación confiable de eventos.
 * Se escribe en la misma transacción que el cambio de estado del pedido.
 * Un scheduler (OutboxRelayScheduler) publica los eventos PENDING a RabbitMQ.
 */
@Entity
@Table(name = "outbox_events", indexes = {
        @Index(name = "idx_outbox_events_status", columnList = "status")
})
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(columnDefinition = "uuid", updatable = false, nullable = false)
    private UUID id;

    @Column(name = "aggregate_type", nullable = false, length = 50)
    private String aggregateType;   // "ORDER"

    @Column(name = "aggregate_id", nullable = false, columnDefinition = "uuid")
    private UUID aggregateId;

    @Column(name = "event_type", nullable = false, length = 100)
    private String eventType;       // "ORDER_CREATED", "ORDER_CONFIRMED", etc.

    @Column(name = "routing_key", nullable = false, length = 100)
    private String routingKey;      // RabbitMQ routing key: "order.created"

    @Column(nullable = false, columnDefinition = "jsonb")
    private String payload;         // JSON serializado del evento

    @Column(nullable = false, length = 20)
    @Builder.Default
    private String status = "PENDING";  // PENDING | PUBLISHED | FAILED

    @Column(name = "retry_count", nullable = false)
    @Builder.Default
    private Integer retryCount = 0;

    @CreationTimestamp
    @Column(name = "created_at", updatable = false, nullable = false, columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime createdAt;

    @Column(name = "published_at", columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime publishedAt;
}
