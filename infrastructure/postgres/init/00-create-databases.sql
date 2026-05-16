-- ─────────────────────────────────────────────────────────────────────────────
-- FastOrder HA — Script de inicialización de bases de datos
-- Se ejecuta automáticamente al levantar el contenedor PostgreSQL por primera vez.
-- ─────────────────────────────────────────────────────────────────────────────
-- Nota: cada servicio tiene su propia instancia de PostgreSQL en Docker Compose,
-- por lo que este script solo se incluye como referencia para setup local unificado.

-- Para un PostgreSQL único en local (desarrollo sin Docker):
-- psql -U postgres -f 00-create-databases.sql

CREATE DATABASE menu_db;
CREATE DATABASE order_db;
CREATE DATABASE inventory_db;
CREATE DATABASE kitchen_db;
CREATE DATABASE notification_db;

-- Usuarios por servicio (principio de mínimo privilegio)
CREATE USER menu_user         WITH PASSWORD 'menu_secret_2024';
CREATE USER order_user        WITH PASSWORD 'order_secret_2024';
CREATE USER inventory_user    WITH PASSWORD 'inventory_secret_2024';
CREATE USER kitchen_user      WITH PASSWORD 'kitchen_secret_2024';
CREATE USER notification_user WITH PASSWORD 'notification_secret_2024';

-- Permisos
GRANT ALL PRIVILEGES ON DATABASE menu_db         TO menu_user;
GRANT ALL PRIVILEGES ON DATABASE order_db        TO order_user;
GRANT ALL PRIVILEGES ON DATABASE inventory_db    TO inventory_user;
GRANT ALL PRIVILEGES ON DATABASE kitchen_db      TO kitchen_user;
GRANT ALL PRIVILEGES ON DATABASE notification_db TO notification_user;
