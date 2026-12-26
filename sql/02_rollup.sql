SELECT d.region, f.store_id,
       GROUPING(d.region) AS region_total,
       GROUPING(f.store_id) AS store_total,
       SUM(f.net_sales) AS net_sales
FROM analytics.fact_sales AS f
JOIN analytics.dim_store AS d ON f.store_id = d.store_id
GROUP BY ROLLUP (d.region, f.store_id)
ORDER BY region_total, d.region, store_total, f.store_id;
