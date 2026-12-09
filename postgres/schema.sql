-- Source schema for the CDC pipeline (database: shop)

CREATE TABLE customers (
    id          SERIAL PRIMARY KEY,
    first_name  TEXT        NOT NULL,
    last_name   TEXT        NOT NULL,
    email       TEXT        NOT NULL UNIQUE,
    city        TEXT,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    id           SERIAL PRIMARY KEY,
    customer_id  INT           NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
    amount       NUMERIC(10,2) NOT NULL,
    status       TEXT          NOT NULL DEFAULT 'NEW',
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- FULL = update/delete events carry the complete old row in "before",
-- not just the primary key. Easier to learn from; costs more WAL.
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE orders    REPLICA IDENTITY FULL;

-- Least-privilege user for Debezium: can stream WAL and read the tables for the snapshot.
CREATE ROLE cdc_user WITH LOGIN REPLICATION PASSWORD :'cdc_password';
GRANT USAGE  ON SCHEMA public TO cdc_user;
GRANT SELECT ON customers, orders TO cdc_user;

-- Publication created up front by the owner, so Debezium does not need table ownership.
CREATE PUBLICATION cdc_pub FOR TABLE customers, orders;

-- Seed data (becomes op = 'r' snapshot events when the connector first starts)
INSERT INTO customers (first_name, last_name, email, city) VALUES
    ('Aarav',  'Shah',   'aarav.shah@example.com',   'Ahmedabad'),
    ('Diya',   'Patel',  'diya.patel@example.com',   'Pune'),
    ('Kabir',  'Mehta',  'kabir.mehta@example.com',  'Mumbai'),
    ('Isha',   'Rao',    'isha.rao@example.com',     'Bengaluru'),
    ('Vihaan', 'Gupta',  'vihaan.gupta@example.com', 'Delhi');

INSERT INTO orders (customer_id, amount, status) VALUES
    (1, 1250.00, 'NEW'),
    (1,  499.50, 'SHIPPED'),
    (2, 3200.00, 'NEW'),
    (3,  150.75, 'DELIVERED'),
    (5,  899.00, 'NEW');
