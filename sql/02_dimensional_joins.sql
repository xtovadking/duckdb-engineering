SELECT p.category,
       COALESCE(c.customer_segment, 'Unidentified') AS customer_segment,
       COUNT(*) AS sales_lines,
       SUM(f.net_sales) AS net_sales
FROM analytics.fact_sales AS f
JOIN analytics.dim_product AS p
  ON f.product_id = p.product_id
LEFT JOIN analytics.dim_customer AS c
  ON f.customer_id = c.customer_id
GROUP BY p.category, COALESCE(c.customer_segment, 'Unidentified')
ORDER BY p.category, customer_segment;
