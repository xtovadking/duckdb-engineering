SELECT COUNT(*) AS sales_lines,
       SUM(net_sales) AS net_sales
FROM analytics.fact_sales
WHERE store_id = 'S01'
  AND sales_date >= DATE '2026-01-15'
  AND sales_date < DATE '2026-01-22';
