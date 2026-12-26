{{ config(materialized='incremental',
          incremental_strategy='merge',
          unique_key=['movement_id'],
          on_schema_change='fail') }}

select s.movement_id, s.store_id, s.product_id, s.movement_at, s.movement_date, s.movement_type, s.quantity_delta, s.updated_at, s.source_version
from {{ ref('int_inventory_events') }} as s

{% if is_incremental() %}
where not exists (
    select 1 from {{ this }} as t
    where t.movement_id = s.movement_id
      and t.source_version >= s.source_version
)
{% endif %}
