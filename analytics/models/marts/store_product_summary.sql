WITH sales AS (
    SELECT store_id, product_id,
           SUM(quantity) AS units_sold,
           SUM(net_sales) AS net_sales
    FROM {{ ref('fact_sales') }}
    GROUP BY store_id, product_id
)
SELECT COALESCE(s.store_id, i.store_id) AS store_id,
       COALESCE(s.product_id, i.product_id) AS product_id,
       COALESCE(s.units_sold, 0) AS units_sold,
       COALESCE(s.net_sales, CAST(0 AS DECIMAL(38,2))) AS net_sales,
       i.inventory_on_hand
FROM sales s
FULL OUTER JOIN {{ ref('inventory_balance_by_store_product') }} i
    ON s.store_id = i.store_id AND s.product_id = i.product_id
