CREATE OR REPLACE VIEW analytics.daily_store_sales AS
SELECT sales_date, store_id,
       COUNT(*) AS sales_line_count,
       COUNT(DISTINCT order_id) AS order_count,
       SUM(quantity) AS units_sold,
       SUM(net_sales) AS net_sales
FROM analytics.fact_sales
GROUP BY sales_date, store_id;

CREATE OR REPLACE VIEW analytics.category_sales AS
SELECT p.category,
       COUNT(*) AS sales_line_count,
       COUNT(DISTINCT f.order_id) AS order_count,
       SUM(f.quantity) AS units_sold,
       SUM(f.net_sales) AS net_sales
FROM analytics.fact_sales f
JOIN analytics.dim_product p USING (product_id)
GROUP BY p.category;

CREATE OR REPLACE VIEW analytics.inventory_balance_by_store_product AS
SELECT store_id, product_id, SUM(quantity_delta) AS inventory_on_hand
FROM analytics.fact_inventory_movements
GROUP BY store_id, product_id;

CREATE OR REPLACE VIEW analytics.store_product_summary AS
WITH sales AS (
    SELECT store_id, product_id,
           SUM(quantity) AS units_sold,
           SUM(net_sales) AS net_sales
    FROM analytics.fact_sales
    GROUP BY store_id, product_id
)
SELECT COALESCE(s.store_id, i.store_id) AS store_id,
       COALESCE(s.product_id, i.product_id) AS product_id,
       COALESCE(s.units_sold, 0) AS units_sold,
       COALESCE(s.net_sales, CAST(0 AS DECIMAL(38,2))) AS net_sales,
       i.inventory_on_hand
FROM sales s
FULL OUTER JOIN analytics.inventory_balance_by_store_product i
    ON s.store_id = i.store_id AND s.product_id = i.product_id;
