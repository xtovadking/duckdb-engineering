select supplier_id, supplier_name, updated_at, source_version
from {{ source('edap_staging', 'suppliers') }}
