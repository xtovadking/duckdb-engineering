-- Run only in the Chapter 5 sales-delta lab after bootstrapping staging.
CREATE TABLE edap_meta.ingestion_checkpoint (
    stream VARCHAR PRIMARY KEY,
    watermark TIMESTAMPTZ NOT NULL,
    last_batch_id VARCHAR
);
CREATE TABLE edap_meta.applied_batches (
    batch_id VARCHAR PRIMARY KEY,
    watermark TIMESTAMPTZ NOT NULL,
    inserted_rows BIGINT NOT NULL,
    updated_rows BIGINT NOT NULL,
    sales_lines BIGINT NOT NULL,
    net_sales DECIMAL(38,2) NOT NULL,
    published BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE TABLE edap_meta.quarantine (
    batch_id VARCHAR NOT NULL,
    row_sha256 VARCHAR NOT NULL,
    reason VARCHAR NOT NULL,
    payload JSON NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (batch_id, row_sha256, reason)
);
