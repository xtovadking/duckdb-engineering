CREATE SCHEMA IF NOT EXISTS lab;

CREATE TABLE IF NOT EXISTS lab.sales_sample (
    order_id VARCHAR NOT NULL,
    line_number INTEGER NOT NULL,
    store_id VARCHAR NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price DECIMAL(18,2) NOT NULL CHECK (unit_price >= 0),
    discount_amount DECIMAL(18,2) NOT NULL CHECK (discount_amount >= 0),
    PRIMARY KEY (order_id, line_number),
    CHECK (discount_amount <= quantity * unit_price)
);

INSERT INTO lab.sales_sample VALUES
    ('O1001', 1, 'S01', 2, 25.00, 5.00),
    ('O1001', 2, 'S01', 1, 15.00, 0.00)
ON CONFLICT (order_id, line_number) DO NOTHING;
