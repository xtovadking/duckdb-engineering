-- Execute from EDAP root, using the disposable data/ch03_lab directory.
SET threads = 1;
SET TimeZone = 'UTC';

COPY (
    SELECT * FROM analytics.fact_sales
    ORDER BY sales_date, store_id, order_id, line_number
) TO 'data/ch03_lab/sales_zstd.parquet'
(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 16384);

COPY (
    SELECT * FROM analytics.fact_sales
    ORDER BY sales_date, store_id, order_id, line_number
) TO 'data/ch03_lab/sales_snappy.parquet'
(FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE 16384);

SELECT row_group_id, row_group_num_rows, compression,
       stats_min_value, stats_max_value
FROM parquet_metadata('data/ch03_lab/sales_zstd.parquet')
WHERE path_in_schema = 'sales_date'
ORDER BY row_group_id;
