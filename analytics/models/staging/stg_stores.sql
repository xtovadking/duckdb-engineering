select store_id, store_name, region, updated_at, source_version
from {{ source('edap_staging', 'stores') }}
