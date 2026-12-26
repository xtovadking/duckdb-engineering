select order_id, line_number, product_id, store_id, customer_id, sold_at, quantity, unit_price, discount_amount, currency, updated_at, source_version
from {{ source('edap_staging', 'sales_lines') }}
