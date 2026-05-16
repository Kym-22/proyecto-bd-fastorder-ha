package com.fastorder.notification.domain.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Notificación enviada a un cliente.
 * La clave de idempotencia (eventId + channel) garantiza que el mismo evento
 * no genere notificaciones duplicadas aunque se consuma múltiples veces.
 */
@Entity
@Table(name = "notifications", indexes = {
        @Index(name = "idx_notifications_order_id",    columnList = "order_id"),
        @Index(name = "idx_notifications_customer_id", columnList = "customer_id")
}, uniqueConstraints = {
        @UniqueConstraint(name = "uk_notification_idempotency", columnNames = "idempotency_key")
})
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Notification {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(columnDefinition = "uuid", updatable = false, nullable = false)
    private UUID id;

    @Column(name = "idempotency_key", nullable = false, unique = true, length = 255)
    private String idempotencyKey;  // "{eventId}:{channel}"

    @Column(name = "order_id", nullable = false, columnDefinition = "uuid")
    private UUID orderId;

    @Column(name = "customer_id", nullable = false, columnDefinition = "uuid")
    private UUID customerId;

    @Column(name = "event_type", nullable = false, length = 100)
    private String eventType;

    @Column(nullable = false, length = 20)
    @Builder.Default
    private String channel = "LOG";   // LOG | EMAIL | PUSH | SMS

    @Column(nullable = false, columnDefinition = "text")
    private String content;

    @Column(nullable = false, length = 20)
    @Builder.Default
    private String status = "SENT";   // SENT | FAILED

    @CreationTimestamp
    @Column(name = "sent_at", updatable = false, nullable = false, columnDefinition = "TIMESTAMPTZ")
    private OffsetDateTime sentAt;
}
