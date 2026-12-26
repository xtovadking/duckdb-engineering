WITH bounds AS (
    SELECT MIN(event_date) AS first_day, MAX(event_date) AS last_day
    FROM (
        SELECT sales_date AS event_date FROM {{ ref('fact_sales') }}
        UNION ALL
        SELECT movement_date AS event_date
        FROM {{ ref('fact_inventory_movements') }}
    ) AS dates
)
SELECT CAST(calendar_date AS DATE) AS date_key,
       YEAR(calendar_date) AS calendar_year,
       MONTH(calendar_date) AS calendar_month,
       DAY(calendar_date) AS day_of_month
FROM bounds,
LATERAL generate_series(first_day, last_day, INTERVAL '1 day')
    AS days(calendar_date)
