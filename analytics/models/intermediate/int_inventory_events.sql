SELECT movement_id, store_id, product_id, movement_at,
       CAST(movement_at AT TIME ZONE 'UTC' AS DATE) AS movement_date,
       movement_type, quantity_delta, updated_at, source_version
FROM {{ ref('stg_inventory_movements') }}
