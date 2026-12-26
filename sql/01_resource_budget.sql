-- Illustrative per-instance settings, not an operating-system RSS limit.
SET threads = 2;
SET memory_limit = '512MB';
SET temp_directory = 'data/tmp';
SET max_temp_directory_size = '1GB';

SELECT name, value
FROM duckdb_settings()
WHERE name IN (
    'threads', 'memory_limit',
    'temp_directory', 'max_temp_directory_size'
)
ORDER BY name;
