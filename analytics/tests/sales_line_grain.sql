select order_id, line_number
from {{ ref('fact_sales') }}
group by order_id, line_number
having count(*) > 1
