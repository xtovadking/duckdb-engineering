(select order_id, line_number, product_id, store_id, customer_id, sold_at, sales_date, quantity, unit_price, discount_amount, currency, gross_sales, net_sales, updated_at, source_version from {{ ref('int_sales_enriched') }}
 except all select order_id, line_number, product_id, store_id, customer_id, sold_at, sales_date, quantity, unit_price, discount_amount, currency, gross_sales, net_sales, updated_at, source_version from {{ ref('fact_sales') }})
union all
(select order_id, line_number, product_id, store_id, customer_id, sold_at, sales_date, quantity, unit_price, discount_amount, currency, gross_sales, net_sales, updated_at, source_version from {{ ref('fact_sales') }}
 except all select order_id, line_number, product_id, store_id, customer_id, sold_at, sales_date, quantity, unit_price, discount_amount, currency, gross_sales, net_sales, updated_at, source_version from {{ ref('int_sales_enriched') }})
