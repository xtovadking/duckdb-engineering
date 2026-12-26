-- Fresh disposable output directory. Execute from EDAP root.
SET threads = 1;
SET TimeZone = 'UTC';

COPY (
    SELECT * FROM analytics.fact_sales
    ORDER BY store_id, sales_date, order_id, line_number
) TO 'data/ch03_lab/partitioned_sales'
(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 16384,
 PARTITION_BY (store_id));

SELECT COUNT(*) AS sales_lines, SUM(net_sales) AS net_sales
FROM read_parquet(
    'data/ch03_lab/partitioned_sales/store_id=*/*.parquet',
    hive_partitioning = true
)
WHERE store_id = 'S01'
  AND sales_date >= DATE '2026-01-10'
  AND sales_date < DATE '2026-01-12';
