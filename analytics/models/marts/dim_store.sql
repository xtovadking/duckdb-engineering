SELECT store_id, store_name, region
FROM {{ ref('stg_stores') }}
