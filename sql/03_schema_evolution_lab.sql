-- Two non-overlapping, disposable projections of existing sales facts.
COPY (
    SELECT order_id, line_number, net_sales
    FROM analytics.fact_sales
    ORDER BY order_id, line_number LIMIT 3
) TO 'data/ch03_lab/schema_v1.parquet' (FORMAT PARQUET);

COPY (
    SELECT order_id, line_number, net_sales,
           'online'::VARCHAR AS channel
    FROM analytics.fact_sales
    ORDER BY order_id, line_number LIMIT 3 OFFSET 3
) TO 'data/ch03_lab/schema_v2.parquet' (FORMAT PARQUET);

SELECT order_id, line_number, net_sales, channel
FROM read_parquet(
    ['data/ch03_lab/schema_v1.parquet',
     'data/ch03_lab/schema_v2.parquet'],
    union_by_name = true
)
ORDER BY order_id, line_number;
