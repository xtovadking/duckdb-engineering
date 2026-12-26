CREATE TABLE lab.daily_product_store_sales AS
SELECT sales_date, store_id, product_id,
       COUNT(*) AS sales_lines,
       SUM(net_sales) AS net_sales
FROM analytics.fact_sales
GROUP BY sales_date, store_id, product_id
