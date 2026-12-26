-- Optional SeaweedFS 4.59 loopback REST profile; separate table bucket.
-- Script binds credentials from trusted environment. Do not run as a SQL batch.
-- phase: load
LOAD httpfs;
LOAD iceberg;
-- phase: storage
CREATE SECRET edap_iceberg_storage (
    TYPE s3, PROVIDER config, KEY_ID ?, SECRET ?,
    ENDPOINT '127.0.0.1:8333', URL_STYLE 'path', USE_SSL false,
    REGION 'us-east-1'
);
-- phase: auth
CREATE SECRET edap_iceberg_catalog (
    TYPE iceberg, CLIENT_ID ?, CLIENT_SECRET ?,
    OAUTH2_SERVER_URI 'http://127.0.0.1:8181/v1/oauth/tokens'
);
-- phase: attach
ATTACH 'edap-iceberg' AS iceberg_lab (
    TYPE iceberg, URI 'http://127.0.0.1:8181',
    SECRET edap_iceberg_catalog
);
