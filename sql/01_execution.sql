-- Run in a DuckDB session opened from the EDAP repository root.
CREATE TEMP TABLE sales_preview AS
SELECT store_id, quantity, unit_price, discount_amount
FROM read_csv(
    'data/raw/sales_lines.csv',
    header = true,
    types = {
        'store_id': 'VARCHAR',
        'quantity': 'INTEGER',
        'unit_price': 'DECIMAL(18,2)',
        'discount_amount': 'DECIMAL(18,2)'
    }
);

EXPLAIN
SELECT store_id,
       SUM(quantity * unit_price - discount_amount) AS net_sales
FROM sales_preview
WHERE quantity >= 2
GROUP BY store_id;
