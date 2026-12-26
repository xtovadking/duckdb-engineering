select movement_id, store_id, product_id, movement_at, movement_type, quantity_delta, updated_at, source_version
from {{ source('edap_staging', 'inventory_movements') }}
