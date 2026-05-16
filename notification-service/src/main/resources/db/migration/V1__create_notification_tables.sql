-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — notification-service
-- V1: Historial de notificaciones con idempotencia
-- ─────────────────────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE notifications (
    id               UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key  VARCHAR(255) NOT NULL,
    order_id         UUID         NOT NULL,
    customer_id      UUID         NOT NULL,
    event_type       VARCHAR(100) NOT NULL,
    channel          VARCHAR(20)  NOT NULL DEFAULT 'LOG',
    content          TEXT         NOT NULL,
    status           VARCHAR(20)  NOT NULL DEFAULT 'SENT',
    sent_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_notification_idempotency UNIQUE (idempotency_key),
    CONSTRAINT chk_notification_channel CHECK (channel IN ('LOG','EMAIL','PUSH','SMS')),
    CONSTRAINT chk_notification_status  CHECK (status IN ('SENT','FAILED'))
);

COMMENT ON TABLE notifications IS 'Historial de notificaciones enviadas a clientes';
COMMENT ON COLUMN notifications.idempotency_key IS '{eventId}:{channel} — previene notificaciones duplicadas';

CREATE INDEX idx_notifications_order_id    ON notifications (order_id);
CREATE INDEX idx_notifications_customer_id ON notifications (customer_id);
CREATE INDEX idx_notifications_event_type  ON notifications (event_type);
