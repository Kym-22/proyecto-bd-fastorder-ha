-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — inventory-service
-- V1: Stock de ingredientes/platos con optimistic locking e idempotencia
-- ─────────────────────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ─── Inventario por plato ─────────────────────────────────────────────────────
CREATE TABLE inventory_items (
    id                   UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    menu_item_id         UUID        NOT NULL,
    menu_item_name       VARCHAR(255) NOT NULL,
    quantity_available   INTEGER     NOT NULL DEFAULT 0 CHECK (quantity_available >= 0),
    quantity_reserved    INTEGER     NOT NULL DEFAULT 0 CHECK (quantity_reserved >= 0),
    unit                 VARCHAR(20) NOT NULL DEFAULT 'UNIT',
    low_stock_threshold  INTEGER     NOT NULL DEFAULT 10,
    version              BIGINT      NOT NULL DEFAULT 0,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_inventory_menu_item UNIQUE (menu_item_id)
);

COMMENT ON TABLE inventory_items IS 'Stock disponible y reservado por plato del menú';
COMMENT ON COLUMN inventory_items.version IS 'Optimistic lock — previene doble descuento de stock concurrente';
COMMENT ON COLUMN inventory_items.quantity_reserved IS 'Stock bloqueado por pedidos confirmados pero no entregados';

-- ─── Reservas de stock por pedido (garantía de idempotencia) ─────────────────
CREATE TABLE stock_reservations (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id     UUID        NOT NULL,
    menu_item_id UUID        NOT NULL,
    quantity     INTEGER     NOT NULL CHECK (quantity > 0),
    status       VARCHAR(20) NOT NULL DEFAULT 'RESERVED',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_stock_reservation_order_item UNIQUE (order_id, menu_item_id),
    CONSTRAINT chk_reservation_status CHECK (status IN ('RESERVED', 'RELEASED', 'CONSUMED'))
);

COMMENT ON TABLE stock_reservations IS 'Una fila por (order_id, menu_item_id) — idempotencia de reservas';
COMMENT ON CONSTRAINT uk_stock_reservation_order_item ON stock_reservations
    IS 'Previene reservas duplicadas si el mensaje OrderCreated llega dos veces';

-- ─── Outbox ───────────────────────────────────────────────────────────────────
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

    CONSTRAINT chk_inv_outbox_status CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED'))
);

-- ─── Índices ─────────────────────────────────────────────────────────────────
CREATE INDEX idx_inventory_menu_item_id      ON inventory_items (menu_item_id);
CREATE INDEX idx_stock_reservations_order_id ON stock_reservations (order_id);
CREATE INDEX idx_inv_outbox_pending          ON outbox_events (created_at ASC) WHERE status = 'PENDING';

-- ─── Trigger updated_at ──────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = NOW(); RETURN NEW; END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_inventory_updated_at
    BEFORE UPDATE ON inventory_items
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER trg_reservations_updated_at
    BEFORE UPDATE ON stock_reservations
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ─── Datos semilla para desarrollo ───────────────────────────────────────────
-- Nota: los menu_item_id deben coincidir con los creados en menu-service.
-- En local se pueden ajustar manualmente; para docker-compose se usa seed-data.sh
INSERT INTO inventory_items (menu_item_id, menu_item_name, quantity_available, low_stock_threshold) VALUES
    (gen_random_uuid(), 'Ensalada César',        50, 5),
    (gen_random_uuid(), 'Sopa del día',          30, 5),
    (gen_random_uuid(), 'Pollo a la plancha',    40, 10),
    (gen_random_uuid(), 'Pasta Carbonara',       35, 10),
    (gen_random_uuid(), 'Filete de res',         20, 5),
    (gen_random_uuid(), 'Agua pura',            200, 20),
    (gen_random_uuid(), 'Jugo natural',          60, 10),
    (gen_random_uuid(), 'Flan casero',           25, 5);
