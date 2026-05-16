-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — kitchen-service
-- V3: Agrega customer_id a kitchen_tickets para propagarlo en eventos de outbox
--     y permitir notificaciones al cliente desde notification-service.
-- ─────────────────────────────────────────────────────────────────────────────

ALTER TABLE kitchen_tickets
    ADD COLUMN IF NOT EXISTS customer_id UUID;

COMMENT ON COLUMN kitchen_tickets.customer_id IS
    'ID del cliente — propagado desde order.confirmed para inclusión en eventos outbox';

CREATE INDEX IF NOT EXISTS idx_kitchen_tickets_customer_id
    ON kitchen_tickets (customer_id);

ANALYZE kitchen_tickets;
