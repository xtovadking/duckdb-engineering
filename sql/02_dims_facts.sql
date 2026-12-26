-- Current-snapshot dimensional projections, not historical SCD dimensions.
CREATE OR REPLACE VIEW analytics.dim_product AS
SELECT p.product_id, p.product_name, p.category,
       p.supplier_id, s.supplier_name
FROM staging.products AS p
JOIN staging.suppliers AS s
  ON p.supplier_id = s.supplier_id;

CREATE OR REPLACE VIEW analytics.dim_store AS
SELECT store_id, store_name, region
FROM staging.stores;

CREATE OR REPLACE VIEW analytics.dim_customer AS
SELECT customer_id, customer_segment
FROM staging.customers;

CREATE OR REPLACE VIEW analytics.fact_sales AS
SELECT order_id, line_number, product_id, store_id, customer_id,
       sold_at, CAST(sold_at AT TIME ZONE 'UTC' AS DATE) AS sales_date,
       quantity, unit_price, discount_amount, currency,
       quantity * unit_price AS gross_sales,
       quantity * unit_price - discount_amount AS net_sales,
       updated_at, source_version
FROM staging.sales_lines;

CREATE OR REPLACE VIEW analytics.fact_inventory_movements AS
SELECT movement_id, store_id, product_id, movement_at,
       CAST(movement_at AT TIME ZONE 'UTC' AS DATE) AS movement_date,
       movement_type, quantity_delta, updated_at, source_version
FROM staging.inventory_movements;

-- Continuous date spine from the earliest to the latest fact event in UTC.
CREATE OR REPLACE VIEW analytics.dim_date AS
WITH bounds AS (
    SELECT MIN(event_date) AS first_day, MAX(event_date) AS last_day
    FROM (
        SELECT sales_date AS event_date FROM analytics.fact_sales
        UNION ALL
        SELECT movement_date AS event_date
        FROM analytics.fact_inventory_movements
    ) AS dates
)
SELECT CAST(calendar_date AS DATE) AS date_key,
       YEAR(calendar_date) AS calendar_year,
       MONTH(calendar_date) AS calendar_month,
       DAY(calendar_date) AS day_of_month
FROM bounds,
LATERAL generate_series(first_day, last_day, INTERVAL '1 day')
    AS days(calendar_date);
