-- Optional loopback environment. Pre-create catalog DB/schema and ordinary S3 bucket.
-- Script supplies two temporary S3 credentials from trusted environment and libpq passfile.
-- phase: load
LOAD ducklake;
LOAD postgres;
LOAD httpfs;
-- phase: secret
CREATE SECRET edap_lake_storage (
    TYPE s3, PROVIDER config, KEY_ID ?, SECRET ?,
    ENDPOINT '127.0.0.1:8333', URL_STYLE 'path', USE_SSL false,
    REGION 'us-east-1', SCOPE 's3://edap-lab/ducklake/'
);
-- phase: attach
ATTACH 'ducklake:postgres:host=127.0.0.1 port=5433 dbname=edap_lake user=edap_lake_writer'
AS lake (
    DATA_PATH 's3://edap-lab/ducklake/',
    METADATA_SCHEMA 'ducklake',
    DUCKLAKE_VERSION '1.1',
    DATA_INLINING_ROW_LIMIT 0
);
