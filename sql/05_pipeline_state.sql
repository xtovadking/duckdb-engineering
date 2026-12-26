CREATE TABLE edap_meta.pipeline_checkpoint (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    base_manifest_sha256 VARCHAR NOT NULL,
    watermark TIMESTAMPTZ NOT NULL,
    last_batch_id VARCHAR
);
CREATE TABLE edap_meta.pipeline_batches (
    batch_id VARCHAR PRIMARY KEY,
    watermark TIMESTAMPTZ NOT NULL,
    status VARCHAR NOT NULL CHECK (status IN ('landing','landed','rejected','committed','published')),
    inserted_rows BIGINT,
    updated_rows BIGINT,
    metrics JSON
);
CREATE TABLE edap_meta.pipeline_quarantine (
    batch_id VARCHAR NOT NULL,
    resource VARCHAR NOT NULL,
    row_sha256 VARCHAR NOT NULL,
    reason VARCHAR NOT NULL,
    payload JSON NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY(batch_id,resource,row_sha256,reason)
);
CREATE TABLE edap_meta.pipeline_events (
    batch_id VARCHAR,
    phase VARCHAR NOT NULL,
    error_class VARCHAR NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
);
