{{ config(materialized='incremental',
          incremental_strategy='merge',
          unique_key=['order_id', 'line_number'],
          on_schema_change='fail') }}

select s.order_id, s.line_number, s.product_id, s.store_id, s.customer_id, s.sold_at, s.sales_date, s.quantity, s.unit_price, s.discount_amount, s.currency, s.gross_sales, s.net_sales, s.updated_at, s.source_version
from {{ ref('int_sales_enriched') }} as s

{% if is_incremental() %}
where not exists (
    select 1 from {{ this }} as t
    where t.order_id = s.order_id
      and t.line_number = s.line_number
      and t.source_version >= s.source_version
)
{% endif %}
