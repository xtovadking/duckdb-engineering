select order_id, line_number
from {{ ref('fact_sales') }}
where quantity is null or quantity <= 0
   or unit_price is null or unit_price < 0
   or discount_amount is null or discount_amount < 0
   or gross_sales is distinct from quantity * unit_price
   or net_sales is distinct from gross_sales - discount_amount
   or net_sales < 0 or currency is distinct from 'USD'
