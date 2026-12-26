-- Supply an explicit, trusted committed metadata JSON path.
-- Use the same pinned path for reproducible analytics.
SELECT COUNT(*) AS sales_records, SUM(net_sales) AS net_sales
FROM iceberg_scan(?);
