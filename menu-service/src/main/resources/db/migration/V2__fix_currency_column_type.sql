-- Fix: currency was CHAR(3) but Hibernate expects VARCHAR(3)
ALTER TABLE menu_items ALTER COLUMN currency TYPE VARCHAR(3);
