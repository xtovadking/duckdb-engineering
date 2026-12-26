WITH joined_sales AS (
    SELECT f.order_id, f.line_number, f.net_sales
    FROM analytics.fact_sales AS f
    JOIN analytics.dim_product AS p USING (product_id)
    JOIN analytics.dim_store AS s USING (store_id)
    JOIN analytics.dim_date AS d ON f.sales_date = d.date_key
    LEFT JOIN analytics.dim_customer AS c USING (customer_id)
), key_counts AS (
    SELECT order_id, line_number, COUNT(*) AS n
    FROM joined_sales
    GROUP BY order_id, line_number
)
SELECT 'duplicate_sales_keys' AS check_name, COUNT(*) AS violations
FROM (
    SELECT order_id, line_number FROM analytics.fact_sales
    GROUP BY order_id, line_number HAVING COUNT(*) <> 1
)
UNION ALL
SELECT 'sales_join_grain', COUNT(*)
FROM analytics.fact_sales AS f
LEFT JOIN key_counts AS j USING (order_id, line_number)
WHERE j.n IS DISTINCT FROM 1
UNION ALL
SELECT 'missing_customer_dimension', COUNT(*)
FROM analytics.fact_sales AS f
LEFT JOIN analytics.dim_customer AS c USING (customer_id)
WHERE f.customer_id IS NOT NULL AND c.customer_id IS NULL
UNION ALL
SELECT 'sales_amount_identity', COUNT(*)
FROM analytics.fact_sales
WHERE net_sales IS DISTINCT FROM gross_sales - discount_amount
UNION ALL
SELECT 'sales_source_keys', COUNT(*)
FROM (
    (SELECT order_id, line_number FROM staging.sales_lines
     EXCEPT ALL SELECT order_id, line_number FROM analytics.fact_sales)
    UNION ALL
    (SELECT order_id, line_number FROM analytics.fact_sales
     EXCEPT ALL SELECT order_id, line_number FROM staging.sales_lines)
)
UNION ALL
SELECT 'inventory_source_keys', COUNT(*)
FROM (
    (SELECT movement_id FROM staging.inventory_movements
     EXCEPT ALL SELECT movement_id FROM analytics.fact_inventory_movements)
    UNION ALL
    (SELECT movement_id FROM analytics.fact_inventory_movements
     EXCEPT ALL SELECT movement_id FROM staging.inventory_movements)
)
UNION ALL
SELECT 'baseline_sales_metrics', COUNT(*)
FROM analytics.business_kpis AS k CROSS JOIN analytics.sales_baseline AS b
WHERE k.gross_sales IS DISTINCT FROM b.gross_sales
   OR k.net_sales IS DISTINCT FROM b.net_sales
   OR k.units_sold IS DISTINCT FROM b.units_sold
   OR k.order_count IS DISTINCT FROM b.order_count
UNION ALL
SELECT 'baseline_inventory_metric', COUNT(*)
FROM analytics.business_kpis AS k CROSS JOIN analytics.inventory_baseline AS b
WHERE k.inventory_on_hand IS DISTINCT FROM b.inventory_on_hand;
