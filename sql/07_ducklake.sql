-- Executed one phase per transaction by scripts/ducklake_lab.py.
-- Both verified governed sources are attached READ_ONLY; only lake is writable.
-- phase: load
CREATE SCHEMA lake.analytics;
CREATE TABLE lake.analytics.fact_sales AS
SELECT * FROM release_a.analytics.fact_sales;
CREATE TABLE lake.analytics.fact_inventory_movements AS
SELECT * FROM release_a.analytics.fact_inventory_movements;

-- phase: advance
MERGE INTO lake.analytics.fact_sales AS t
USING release_b.analytics.fact_sales AS s
ON t.order_id = s.order_id AND t.line_number = s.line_number
WHEN MATCHED AND s.source_version > t.source_version THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

MERGE INTO lake.analytics.fact_inventory_movements AS t
USING release_b.analytics.fact_inventory_movements AS s
ON t.movement_id = s.movement_id
WHEN MATCHED AND s.source_version > t.source_version THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

-- phase: evolve
ALTER TABLE lake.analytics.fact_sales
ADD COLUMN quality_status VARCHAR DEFAULT 'validated';
