-- Fix: currency was CHAR(3) but Hibernate expects VARCHAR(3)
ALTER TABLE orders ALTER COLUMN currency TYPE VARCHAR(3);
