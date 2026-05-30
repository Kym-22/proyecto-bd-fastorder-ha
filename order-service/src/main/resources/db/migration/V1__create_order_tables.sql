-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — order-service
-- V1: Tablas para pedidos, items, outbox y claves de idempotencia
-- ─────────────────────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ─── Pedidos ─────────────────────────────────────────────────────────────────
CREATE TABLE orders (
    id               UUID           PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id      UUID           NOT NULL,
    status           VARCHAR(30)    NOT NULL DEFAULT 'PENDING',
    total_amount     NUMERIC(10, 2) NOT NULL CHECK (total_amount > 0),
    currency         CHAR(3)        NOT NULL DEFAULT 'GTQ',
    notes            TEXT,
    idempotency_key  VARCHAR(255)   NOT NULL,
    version          BIGINT         NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_orders_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT chk_orders_status CHECK (status IN (
        'PENDING','CONFIRMED','IN_PREPARATION','READY','DELIVERED','CANCELLING','CANCELLED'
    ))
);

COMMENT ON TABLE orders IS 'Pedidos de clientes — ciclo de vida gestionado por Saga';
COMMENT ON COLUMN orders.version IS 'Optimistic locking para actualizaciones concurrentes';
COMMENT ON COLUMN orders.idempotency_key IS 'Clave única del cliente para prevenir pedidos duplicados';

-- ─── Items del pedido ────────────────────────────────────────────────────────
CREATE TABLE order_items (
    id              UUID           PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id        UUID           NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    menu_item_id    UUID           NOT NULL,
    menu_item_name  VARCHAR(255)   NOT NULL,
    quantity        INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(10, 2) NOT NULL CHECK (unit_price > 0)
);

COMMENT ON COLUMN order_items.menu_item_name IS 'Snapshot del nombre al momento del pedido — inmutable';
COMMENT ON COLUMN order_items.unit_price     IS 'Snapshot del precio al momento del pedido — inmutable';

-- ─── Outbox de eventos ────────────────────────────────────────────────────────
CREATE TABLE outbox_events (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(50) NOT NULL,
    aggregate_id    UUID        NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    routing_key     VARCHAR(100) NOT NULL,
    payload         JSONB       NOT NULL,
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    retry_count     INTEGER     NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ,

    CONSTRAINT chk_outbox_status CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED'))
);

COMMENT ON TABLE outbox_events IS 'Outbox Pattern — eventos a publicar en RabbitMQ de forma confiable';

-- ─── Índices ─────────────────────────────────────────────────────────────────
CREATE INDEX idx_orders_customer_id    ON orders (customer_id);
CREATE INDEX idx_orders_status         ON orders (status);
CREATE INDEX idx_order_items_order_id  ON order_items (order_id);
-- Índice parcial: solo eventos PENDING (la mayoría se publicarán pronto)
CREATE INDEX idx_outbox_events_pending ON outbox_events (created_at ASC) WHERE status = 'PENDING';

-- ─── Trigger updated_at ──────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_orders_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
