SELECT store_id, product_id, SUM(quantity_delta) AS inventory_on_hand
FROM {{ ref('fact_inventory_movements') }}
GROUP BY store_id, product_id
