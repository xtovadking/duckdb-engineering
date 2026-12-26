with sales as (
    select count(*) as sales_line_count,
           sum(quantity * unit_price) as gross_sales,
           sum(discount_amount) as total_discount,
           sum(quantity * unit_price - discount_amount) as net_sales,
           sum(quantity) as units_sold,
           count(distinct order_id) as order_count,
           count(*) filter (where customer_id is null) as unidentified_sales_lines
    from {{ source('edap_staging', 'sales_lines') }}
),
inventory as (
    select count(*) as inventory_movement_count,
           sum(quantity_delta) as inventory_on_hand
    from {{ source('edap_staging', 'inventory_movements') }}
),
expected as (select sales.*, inventory.* from sales cross join inventory),
observed as (
    select sales_line_count, gross_sales, total_discount, net_sales,
           units_sold, order_count, unidentified_sales_lines,
           inventory_movement_count, inventory_on_hand
    from {{ ref('business_kpis') }}
)
(select * from expected except all select * from observed)
union all
(select * from observed except all select * from expected)
