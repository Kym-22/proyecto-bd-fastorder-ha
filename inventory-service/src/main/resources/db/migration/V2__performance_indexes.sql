-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — inventory-service
-- V2: Índices de performance para alta concurrencia y escalamiento horizontal
-- ─────────────────────────────────────────────────────────────────────────────

-- ─── Outbox Relay — escalamiento horizontal ───────────────────────────────────
-- El relay usa SELECT FOR UPDATE SKIP LOCKED. Para que sea eficiente:
-- (1) Necesita encontrar rápidamente filas con status='PENDING'.
-- (2) Necesita acceder a created_at para el ORDER BY.
-- Este índice cubre ambas columnas y es parcial (solo PENDING = filas activas).
-- El índice de V1 (idx_inv_outbox_pending) es similar pero sin retry_count.
-- Dropping y recreando con mejor cobertura:
DROP INDEX IF EXISTS idx_inv_outbox_pending;
CREATE INDEX idx_inv_outbox_relay
    ON outbox_events (created_at ASC, retry_count ASC)
    WHERE status = 'PENDING';

-- ─── Idempotencia — lookup por aggregate_id + routing_key ─────────────────────
-- El pre-check de idempotencia para stock.insufficient hace:
--   WHERE aggregate_id = $1 AND routing_key IN ('stock.insufficient')
-- Sin índice: seq scan completo de outbox_events.
CREATE INDEX IF NOT EXISTS idx_inv_outbox_aggregate_routing
    ON outbox_events (aggregate_id, routing_key)
    WHERE status IN ('PENDING', 'PUBLISHED');

-- ─── Cancelación — reservas activas por pedido ───────────────────────────────
-- La query de cancelación busca reservas con status='RESERVED' para un order_id.
-- El índice de V1 solo cubre order_id; este lo extiende para filtrar por status.
CREATE INDEX IF NOT EXISTS idx_stock_reservations_order_status
    ON stock_reservations (order_id, status)
    WHERE status = 'RESERVED';

-- ─── Outbox: cleanup de eventos publicados (job de mantenimiento) ─────────────
-- Para un futuro job que borre eventos PUBLISHED después de N días.
CREATE INDEX IF NOT EXISTS idx_inv_outbox_published_at
    ON outbox_events (published_at)
    WHERE status = 'PUBLISHED';

-- ─── Estadísticas de tablas ───────────────────────────────────────────────────
-- Fuerza actualización de estadísticas para que el planner use los nuevos índices.
ANALYZE inventory_items;
ANALYZE stock_reservations;
ANALYZE outbox_events;

COMMENT ON INDEX idx_inv_outbox_relay IS
    'Soporte para SELECT FOR UPDATE SKIP LOCKED en OutboxRelayScheduler — escalamiento horizontal';
COMMENT ON INDEX idx_inv_outbox_aggregate_routing IS
    'Lookup de idempotencia: existe evento stock.insufficient para este orderId?';
COMMENT ON INDEX idx_stock_reservations_order_status IS
    'Cancelación rápida: reservas RESERVED activas para un orderId';
