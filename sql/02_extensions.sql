-- Illustrative cost history only, not a source of authoritative EDAP costs.
CREATE TEMP TABLE product_cost_history (
    product_id VARCHAR NOT NULL,
    effective_at TIMESTAMPTZ NOT NULL,
    unit_cost DECIMAL(18,2) NOT NULL,
    PRIMARY KEY (product_id, effective_at)
);

INSERT INTO product_cost_history VALUES
    ('P001', TIMESTAMPTZ '2026-01-01 00:00:00+00', 12.00),
    ('P001', TIMESTAMPTZ '2026-01-10 00:00:00+00', 14.00),
    ('P002', TIMESTAMPTZ '2026-01-05 00:00:00+00', 18.00);

CREATE TEMP VIEW sales_with_reference_cost AS
SELECT f.order_id, f.line_number, f.product_id, f.sold_at,
       c.effective_at, c.unit_cost
FROM analytics.fact_sales AS f
ASOF LEFT JOIN product_cost_history AS c
    ON f.product_id = c.product_id
   AND f.sold_at >= c.effective_at;

CREATE TEMP VIEW daily_store_pivot AS
PIVOT analytics.fact_sales
ON store_id IN ('S01', 'S02', 'S03', 'S04')
USING SUM(net_sales)
GROUP BY sales_date;

CREATE TEMP MACRO line_net(q, p, d) AS (q * p - d);

CREATE TEMP VIEW order_details AS
SELECT order_id,
       LIST(STRUCT_PACK(
           line_number := line_number,
           product_id := product_id,
           quantity := quantity,
           net_sales := net_sales
       ) ORDER BY line_number) AS lines
FROM analytics.fact_sales
GROUP BY order_id;
