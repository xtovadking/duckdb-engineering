CREATE SCHEMA staging;
CREATE SCHEMA analytics;
CREATE SCHEMA edap_meta;

CREATE TABLE staging.suppliers (
    supplier_id VARCHAR PRIMARY KEY,
    supplier_name VARCHAR NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    source_version BIGINT NOT NULL CHECK (source_version >= 1)
);

CREATE TABLE staging.products (
    product_id VARCHAR PRIMARY KEY,
    product_name VARCHAR NOT NULL,
    category VARCHAR NOT NULL,
    supplier_id VARCHAR NOT NULL REFERENCES staging.suppliers(supplier_id),
    updated_at TIMESTAMPTZ NOT NULL,
    source_version BIGINT NOT NULL CHECK (source_version >= 1)
);

CREATE TABLE staging.stores (
    store_id VARCHAR PRIMARY KEY,
    store_name VARCHAR NOT NULL,
    region VARCHAR NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    source_version BIGINT NOT NULL CHECK (source_version >= 1)
);

CREATE TABLE staging.customers (
    customer_id VARCHAR PRIMARY KEY,
    customer_segment VARCHAR NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    source_version BIGINT NOT NULL CHECK (source_version >= 1)
);

CREATE TABLE staging.sales_lines (
    order_id VARCHAR NOT NULL,
    line_number INTEGER NOT NULL,
    product_id VARCHAR NOT NULL REFERENCES staging.products(product_id),
    store_id VARCHAR NOT NULL REFERENCES staging.stores(store_id),
    customer_id VARCHAR REFERENCES staging.customers(customer_id),
    sold_at TIMESTAMPTZ NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price DECIMAL(18,2) NOT NULL CHECK (unit_price >= 0),
    discount_amount DECIMAL(18,2) NOT NULL CHECK (discount_amount >= 0),
    currency VARCHAR NOT NULL CHECK (currency = 'USD'),
    updated_at TIMESTAMPTZ NOT NULL,
    source_version BIGINT NOT NULL CHECK (source_version >= 1),
    PRIMARY KEY (order_id, line_number),
    CHECK (discount_amount <= quantity * unit_price)
);

CREATE TABLE staging.inventory_movements (
    movement_id VARCHAR PRIMARY KEY,
    store_id VARCHAR NOT NULL REFERENCES staging.stores(store_id),
    product_id VARCHAR NOT NULL REFERENCES staging.products(product_id),
    movement_at TIMESTAMPTZ NOT NULL,
    movement_type VARCHAR NOT NULL,
    quantity_delta INTEGER NOT NULL CHECK (quantity_delta <> 0),
    updated_at TIMESTAMPTZ NOT NULL,
    source_version BIGINT NOT NULL CHECK (source_version >= 1)
);

CREATE TABLE edap_meta.foundation (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    contract_version VARCHAR NOT NULL,
    manifest_sha256 VARCHAR NOT NULL,
    initialized_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
);

CREATE VIEW analytics.sales_baseline AS
SELECT SUM(quantity * unit_price) AS gross_sales,
       SUM(quantity * unit_price - discount_amount) AS net_sales,
       SUM(quantity) AS units_sold,
       COUNT(DISTINCT order_id) AS order_count
FROM staging.sales_lines;

CREATE VIEW analytics.inventory_baseline AS
SELECT SUM(quantity_delta) AS inventory_on_hand
FROM staging.inventory_movements;
