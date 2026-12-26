CREATE OR REPLACE VIEW analytics.business_kpis AS
WITH sales AS (
    SELECT COUNT(*) AS sales_line_count,
           SUM(gross_sales) AS gross_sales,
           SUM(discount_amount) AS total_discount,
           SUM(net_sales) AS net_sales,
           SUM(quantity) AS units_sold,
           COUNT(DISTINCT order_id) AS order_count,
           COUNT(*) FILTER (WHERE customer_id IS NULL) AS unidentified_sales_lines
    FROM analytics.fact_sales
), inventory AS (
    SELECT COUNT(*) AS inventory_movement_count,
           SUM(quantity_delta) AS inventory_on_hand
    FROM analytics.fact_inventory_movements
)
SELECT sales.*, inventory.*
FROM sales CROSS JOIN inventory;
