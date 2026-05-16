-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — kitchen-service
-- V2: Optimistic Locking, correlationId, updated_at e índices para la Saga
-- ─────────────────────────────────────────────────────────────────────────────

-- ─── Optimistic Locking en kitchen_tickets ───────────────────────────────────
-- Previene actualizaciones perdidas cuando múltiples instancias del
-- kitchen-service intentan transicionar el mismo ticket simultáneamente.
-- La instancia que pierde recibe OptimisticLockingFailureException → retryable.
ALTER TABLE kitchen_tickets
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;

COMMENT ON COLUMN kitchen_tickets.version IS
    'Optimistic Locking — incrementado en cada UPDATE por Hibernate';

-- ─── correlationId para trazabilidad de la Saga ──────────────────────────────
-- Propagado desde order.confirmed → kitchen.ticket.created → order.ready.
-- Permite correlacionar eventos distribuidos en los logs con un único ID.
ALTER TABLE kitchen_tickets
    ADD COLUMN IF NOT EXISTS correlation_id VARCHAR(255);

COMMENT ON COLUMN kitchen_tickets.correlation_id IS
    'ID de correlación de la Saga — propagado desde order.confirmed';

-- ─── updated_at para auditoría ───────────────────────────────────────────────
ALTER TABLE kitchen_tickets
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE OR REPLACE FUNCTION update_kitchen_ticket_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_kitchen_tickets_updated_at
    BEFORE UPDATE ON kitchen_tickets
    FOR EACH ROW EXECUTE FUNCTION update_kitchen_ticket_updated_at();

-- ─── Índices compuestos para FOR UPDATE SKIP LOCKED ──────────────────────────

-- Para findInQueueForUpdateSkipLocked: status='IN_QUEUE' ORDER BY priority DESC, created_at ASC
CREATE INDEX IF NOT EXISTS idx_kitchen_status_priority_created
    ON kitchen_tickets (status, priority DESC, created_at ASC)
    WHERE status = 'IN_QUEUE';

-- Para findInProgressReadyToComplete: status='IN_PROGRESS' AND started_at <= threshold
CREATE INDEX IF NOT EXISTS idx_kitchen_status_started
    ON kitchen_tickets (status, started_at ASC)
    WHERE status = 'IN_PROGRESS';

-- ─── Índice en outbox_events para idempotencia ───────────────────────────────
-- Soporta: existsByAggregateIdAndEventType(ticketId, "KITCHEN_TICKET_CREATED")
CREATE INDEX IF NOT EXISTS idx_kit_outbox_aggregate_event
    ON outbox_events (aggregate_id, event_type);

-- ─── Índice compuesto para el relay SKIP LOCKED ──────────────────────────────
CREATE INDEX IF NOT EXISTS idx_kit_outbox_status_created
    ON outbox_events (status, created_at ASC)
    WHERE status = 'PENDING';

-- ─── Estadísticas ─────────────────────────────────────────────────────────────
ANALYZE kitchen_tickets;
ANALYZE outbox_events;
