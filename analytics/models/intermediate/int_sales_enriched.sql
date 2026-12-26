SELECT order_id, line_number, product_id, store_id, customer_id,
       sold_at, CAST(sold_at AT TIME ZONE 'UTC' AS DATE) AS sales_date,
       quantity, unit_price, discount_amount, currency,
       quantity * unit_price AS gross_sales,
       quantity * unit_price - discount_amount AS net_sales,
       updated_at, source_version
FROM {{ ref('stg_sales_lines') }}
