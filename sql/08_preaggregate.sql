WITH sales_by_key AS (
    SELECT store_id, product_id,
           COUNT(*) AS sales_lines,
           SUM(net_sales) AS net_sales
    FROM analytics.fact_sales
    WHERE sales_date >= DATE '2026-01-15'
      AND sales_date < DATE '2026-01-22'
    GROUP BY store_id, product_id
)
SELECT st.region, p.category,
       CAST(SUM(s.sales_lines) AS BIGINT) AS sales_lines,
       SUM(s.net_sales) AS net_sales
FROM sales_by_key AS s
JOIN analytics.dim_store AS st ON s.store_id = st.store_id
JOIN analytics.dim_product AS p ON s.product_id = p.product_id
WHERE p.category = 'Electronics'
GROUP BY st.region, p.category
ORDER BY st.region, p.category
