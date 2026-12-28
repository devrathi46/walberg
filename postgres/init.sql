-- Tables for the shop database.

CREATE TABLE customers (
  id         INTEGER PRIMARY KEY,
  name       TEXT NOT NULL,
  email      TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
  id          INTEGER PRIMARY KEY,
  customer_id INTEGER NOT NULL REFERENCES customers(id),
  amount      NUMERIC(10,2) NOT NULL,
  status      TEXT NOT NULL,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Put the full old row into the WAL on UPDATE and DELETE, so Debezium can fill in "before".
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE orders REPLICA IDENTITY FULL;

-- Seed data: 5 rows in each table.
INSERT INTO customers (id, name, email) VALUES
  (1, 'Asha Rao',    'asha@example.com'),
  (2, 'Ben Carter',  'ben@example.com'),
  (3, 'Chen Wei',    'chen@example.com'),
  (4, 'Dana Lee',    'dana@example.com'),
  (5, 'Eli Moore',   'eli@example.com');

INSERT INTO orders (id, customer_id, amount, status) VALUES
  (1, 1, 25.50,  'paid'),
  (2, 2, 120.00, 'paid'),
  (3, 3, 9.99,   'pending'),
  (4, 4, 75.25,  'shipped'),
  (5, 5, 310.00, 'paid');
