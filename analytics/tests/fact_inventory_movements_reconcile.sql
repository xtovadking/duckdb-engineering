(select movement_id, store_id, product_id, movement_at, movement_date, movement_type, quantity_delta, updated_at, source_version from {{ ref('int_inventory_events') }}
 except all select movement_id, store_id, product_id, movement_at, movement_date, movement_type, quantity_delta, updated_at, source_version from {{ ref('fact_inventory_movements') }})
union all
(select movement_id, store_id, product_id, movement_at, movement_date, movement_type, quantity_delta, updated_at, source_version from {{ ref('fact_inventory_movements') }}
 except all select movement_id, store_id, product_id, movement_at, movement_date, movement_type, quantity_delta, updated_at, source_version from {{ ref('int_inventory_events') }})
