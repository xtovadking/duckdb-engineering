-- Optional PostgreSQL 17.12 sales-only source lab; run as source DB admin.
-- Never run against an existing production source.
CREATE TABLE IF NOT EXISTS public.sales_lines (
    order_id VARCHAR NOT NULL,
    line_number INTEGER NOT NULL,
    product_id VARCHAR NOT NULL,
    store_id VARCHAR NOT NULL,
    customer_id VARCHAR,
    sold_at TIMESTAMPTZ NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(18,2) NOT NULL CHECK (unit_price >= 0),
    discount_amount NUMERIC(18,2) NOT NULL CHECK (discount_amount >= 0),
    currency VARCHAR NOT NULL CHECK (currency = 'USD'),
    updated_at TIMESTAMPTZ NOT NULL,
    source_version BIGINT NOT NULL CHECK (source_version >= 1),
    PRIMARY KEY (order_id, line_number),
    CHECK (discount_amount <= quantity * unit_price)
);

CREATE INDEX IF NOT EXISTS sales_lines_watermark_idx
    ON public.sales_lines (updated_at, order_id, line_number);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'edap_source_reader') THEN
        CREATE ROLE edap_source_reader NOLOGIN;
    END IF;
END $$;
GRANT USAGE ON SCHEMA public TO edap_source_reader;
GRANT SELECT ON public.sales_lines TO edap_source_reader;
GRANT CONNECT ON DATABASE edap_source TO edap_source_reader;
