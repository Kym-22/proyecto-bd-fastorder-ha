-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — menu-service
-- V1: Tablas iniciales de categorías y platos del menú
-- ─────────────────────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ─── Categorías del menú ─────────────────────────────────────────────────────
CREATE TABLE categories (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    name        VARCHAR(100) NOT NULL,
    description TEXT,
    sort_order  INTEGER     NOT NULL DEFAULT 0,
    active      BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_categories_name UNIQUE (name)
);

COMMENT ON TABLE categories IS 'Categorías del menú (Entradas, Platos principales, Bebidas, etc.)';

-- ─── Platos del menú ─────────────────────────────────────────────────────────
CREATE TABLE menu_items (
    id            UUID           PRIMARY KEY DEFAULT gen_random_uuid(),
    category_id   UUID           NOT NULL REFERENCES categories(id) ON DELETE RESTRICT,
    name          VARCHAR(255)   NOT NULL,
    description   TEXT,
    price         NUMERIC(10, 2) NOT NULL CHECK (price > 0),
    currency      CHAR(3)        NOT NULL DEFAULT 'GTQ',
    image_url     VARCHAR(500),
    prep_time_min INTEGER        NOT NULL DEFAULT 15 CHECK (prep_time_min >= 1),
    active        BOOLEAN        NOT NULL DEFAULT TRUE,
    version       BIGINT         NOT NULL DEFAULT 0,   -- optimistic lock
    created_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE menu_items   IS 'Platos disponibles en el menú del restaurante';
COMMENT ON COLUMN menu_items.version IS 'Versión para optimistic locking — evita actualizaciones concurrentes perdidas';

-- ─── Índices de rendimiento ──────────────────────────────────────────────────
CREATE INDEX idx_menu_items_category_id ON menu_items (category_id);
CREATE INDEX idx_menu_items_active      ON menu_items (active) WHERE active = TRUE;
CREATE INDEX idx_categories_active      ON categories (active) WHERE active = TRUE;

-- ─── Función y trigger para actualizar updated_at automáticamente ─────────────
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_menu_items_updated_at
    BEFORE UPDATE ON menu_items
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ─── Datos semilla para desarrollo ───────────────────────────────────────────
INSERT INTO categories (name, description, sort_order) VALUES
    ('Entradas',          'Aperitivos y ensaladas',        1),
    ('Platos Principales','Platos fuertes del menú',       2),
    ('Bebidas',           'Refrescos, jugos y aguas',      3),
    ('Postres',           'Dulces y postres del día',      4);

INSERT INTO menu_items (category_id, name, description, price, prep_time_min) VALUES
    ((SELECT id FROM categories WHERE name = 'Entradas'),
     'Ensalada César',        'Lechuga romana, crutones, parmesano y aderezo César', 45.00, 10),
    ((SELECT id FROM categories WHERE name = 'Entradas'),
     'Sopa del día',          'Sopa casera preparada con ingredientes frescos',        35.00, 8),
    ((SELECT id FROM categories WHERE name = 'Platos Principales'),
     'Pollo a la plancha',    'Pechuga de pollo a la plancha con arroz y ensalada',   85.00, 20),
    ((SELECT id FROM categories WHERE name = 'Platos Principales'),
     'Pasta Carbonara',       'Pasta con salsa carbonara, tocino y parmesano',         75.00, 15),
    ((SELECT id FROM categories WHERE name = 'Platos Principales'),
     'Filete de res',         'Filete de res a término medio con papas a la francesa',125.00, 25),
    ((SELECT id FROM categories WHERE name = 'Bebidas'),
     'Agua pura',             'Agua purificada 500ml',                                 15.00, 1),
    ((SELECT id FROM categories WHERE name = 'Bebidas'),
     'Jugo natural',          'Jugo de fruta natural del día',                         30.00, 5),
    ((SELECT id FROM categories WHERE name = 'Postres'),
     'Flan casero',           'Flan de vainilla con caramelo',                         40.00, 5);
