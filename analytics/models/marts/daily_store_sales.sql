SELECT sales_date, store_id,
       COUNT(*) AS sales_line_count,
       COUNT(DISTINCT order_id) AS order_count,
       SUM(quantity) AS units_sold,
       SUM(net_sales) AS net_sales
FROM {{ ref('fact_sales') }}
GROUP BY sales_date, store_id
