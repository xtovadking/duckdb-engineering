select product_id, product_name, category, supplier_id, updated_at, source_version
from {{ source('edap_staging', 'products') }}
