-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — order-service
-- V2: kitchen_ticket_id en orders + índices para rendimiento de la Saga
-- ─────────────────────────────────────────────────────────────────────────────

-- ─── kitchen_ticket_id en orders ─────────────────────────────────────────────
-- Almacena la referencia al ticket de kitchen-service.
-- Se rellena cuando KitchenTicketConsumer procesa kitchen.ticket.created.
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS kitchen_ticket_id UUID;

COMMENT ON COLUMN orders.kitchen_ticket_id IS
    'Referencia al ticket de cocina — se asigna al transicionar a IN_PREPARATION';

-- ─── Índice para idempotencia de outbox ──────────────────────────────────────
-- Soporta: existsByAggregateIdAndEventType(orderId, "ORDER_CONFIRMED")
-- Usado en la segunda capa de idempotencia de handleStockReserved.
CREATE INDEX IF NOT EXISTS idx_outbox_aggregate_event
    ON outbox_events (aggregate_id, event_type);

-- ─── Índice de idempotency_key en orders ─────────────────────────────────────
-- Garantiza búsquedas O(1) para la deduplicación de pedidos en la API.
-- (El UNIQUE ya crea un índice implícito; este bloque es solo documentación
--  de que el índice existe y es crítico para el rendimiento.)
-- CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_idempotency_key
--     ON orders (idempotency_key);  -- ya creado por el CONSTRAINT en V1

-- ─── Índice para SELECT FOR UPDATE SKIP LOCKED del outbox relay ──────────────
-- El índice parcial de V1 ya cubre status='PENDING' ORDER BY created_at.
-- Este índice compuesto mejora el plan cuando hay muchos eventos en distintos
-- estados, porque el planner puede filtrar status sin heap fetch.
CREATE INDEX IF NOT EXISTS idx_outbox_status_created
    ON outbox_events (status, created_at ASC)
    WHERE status = 'PENDING';

-- ─── Estadísticas ─────────────────────────────────────────────────────────────
-- Ayuda al planner con estimaciones precisas en tablas de alta escritura.
ANALYZE orders;
ANALYZE outbox_events;
