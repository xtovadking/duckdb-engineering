SELECT p.product_id, p.product_name, p.category,
       p.supplier_id, s.supplier_name
FROM {{ ref('stg_products') }} AS p
JOIN {{ ref('stg_suppliers') }} AS s
  ON p.supplier_id = s.supplier_id
