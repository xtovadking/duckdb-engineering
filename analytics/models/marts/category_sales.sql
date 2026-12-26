SELECT p.category,
       COUNT(*) AS sales_line_count,
       COUNT(DISTINCT f.order_id) AS order_count,
       SUM(f.quantity) AS units_sold,
       SUM(f.net_sales) AS net_sales
FROM {{ ref('fact_sales') }} f
JOIN {{ ref('dim_product') }} p USING (product_id)
GROUP BY p.category
