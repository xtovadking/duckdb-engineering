MERGE INTO staging.sales_lines AS t
USING merge_candidates AS s
ON t.order_id = s.order_id
AND t.line_number = s.line_number
WHEN MATCHED AND s.source_version > t.source_version THEN
    UPDATE SET product_id = s.product_id,
               store_id = s.store_id,
               customer_id = s.customer_id,
               sold_at = s.sold_at,
               quantity = s.quantity,
               unit_price = s.unit_price,
               discount_amount = s.discount_amount,
               currency = s.currency,
               updated_at = s.updated_at,
               source_version = s.source_version
WHEN NOT MATCHED THEN
    INSERT (order_id, line_number, product_id, store_id, customer_id,
            sold_at, quantity, unit_price, discount_amount, currency,
            updated_at, source_version)
    VALUES (s.order_id, s.line_number, s.product_id, s.store_id,
            s.customer_id, s.sold_at, s.quantity, s.unit_price,
            s.discount_amount, s.currency, s.updated_at, s.source_version);
