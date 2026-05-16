-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — kitchen-service
-- V1: Tickets de cocina con idempotencia (UNIQUE en order_id)
-- ─────────────────────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE kitchen_tickets (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id     UUID        NOT NULL,
    status       VARCHAR(30) NOT NULL DEFAULT 'IN_QUEUE',
    priority     INTEGER     NOT NULL DEFAULT 5 CHECK (priority BETWEEN 1 AND 10),
    notes        TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at   TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,

    CONSTRAINT uk_kitchen_ticket_order UNIQUE (order_id),
    CONSTRAINT chk_ticket_status CHECK (status IN ('IN_QUEUE','IN_PROGRESS','COMPLETED','REJECTED'))
);

COMMENT ON CONSTRAINT uk_kitchen_ticket_order ON kitchen_tickets
    IS 'Idempotencia: si OrderConfirmed llega dos veces, solo crea un ticket';

CREATE TABLE ticket_items (
    id             UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    ticket_id      UUID        NOT NULL REFERENCES kitchen_tickets(id) ON DELETE CASCADE,
    menu_item_id   UUID        NOT NULL,
    menu_item_name VARCHAR(255) NOT NULL,
    quantity       INTEGER     NOT NULL CHECK (quantity > 0),
    notes          TEXT
);

CREATE TABLE outbox_events (
    id              UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(50)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    routing_key     VARCHAR(100) NOT NULL,
    payload         JSONB        NOT NULL,
    status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    retry_count     INTEGER      NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ,

    CONSTRAINT chk_kit_outbox_status CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED'))
);

CREATE INDEX idx_kitchen_status     ON kitchen_tickets (status);
CREATE INDEX idx_kitchen_created_at ON kitchen_tickets (created_at);
CREATE INDEX idx_ticket_items_tid   ON ticket_items (ticket_id);
CREATE INDEX idx_kit_outbox_pending ON outbox_events (created_at ASC) WHERE status = 'PENDING';
