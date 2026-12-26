SELECT st.region, p.category,
       CAST(SUM(s.sales_lines) AS BIGINT) AS sales_lines,
       SUM(s.net_sales) AS net_sales
FROM lab.daily_product_store_sales AS s
JOIN analytics.dim_store AS st ON s.store_id = st.store_id
JOIN analytics.dim_product AS p ON s.product_id = p.product_id
WHERE s.sales_date >= DATE '2026-01-15'
  AND s.sales_date < DATE '2026-01-22'
  AND p.category = 'Electronics'
GROUP BY st.region, p.category
ORDER BY st.region, p.category
