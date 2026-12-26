select customer_id, customer_segment, updated_at, source_version
from {{ source('edap_staging', 'customers') }}
