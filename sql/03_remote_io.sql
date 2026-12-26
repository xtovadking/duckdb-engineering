-- Optional local SeaweedFS lab. The shell must supply disposable AWS env credentials.
INSTALL httpfs;
LOAD httpfs;
INSTALL aws;
LOAD aws;
SET aws_default_credentials = false;

CREATE OR REPLACE SECRET edap_s3 (
    TYPE s3,
    PROVIDER credential_chain,
    CHAIN 'env',
    REGION 'us-east-1',
    ENDPOINT '127.0.0.1:8333',
    URL_STYLE 'path',
    USE_SSL false,
    SCOPE 's3://edap-lab/'
);

-- Write ONLY to the dedicated lab bucket/prefix. Requires live S3 service.
COPY (
    SELECT * FROM read_parquet('data/ch03_lab/sales_zstd.parquet')
) TO 's3://edap-lab/workshop/sales.parquet'
(FORMAT PARQUET, COMPRESSION ZSTD);

SELECT COUNT(*) AS sales_lines, SUM(net_sales) AS net_sales
FROM read_parquet('s3://edap-lab/workshop/sales.parquet');
