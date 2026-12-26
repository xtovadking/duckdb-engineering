WITH daily_sales AS (
    SELECT sales_date, store_id,
           SUM(net_sales) AS daily_net_sales
    FROM analytics.fact_sales
    GROUP BY sales_date, store_id
)
SELECT sales_date, store_id, daily_net_sales,
       SUM(daily_net_sales) OVER (
           PARTITION BY store_id ORDER BY sales_date
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS cumulative_net_sales,
       DENSE_RANK() OVER (
           PARTITION BY sales_date ORDER BY daily_net_sales DESC
       ) AS daily_store_rank
FROM daily_sales
ORDER BY sales_date, store_id;
