SELECT DISTINCT
    CAST(FORMAT_DATE('%Y%m%d', forecast_date) AS INT64) AS date_sk,
    forecast_date AS full_date,
    EXTRACT(YEAR FROM forecast_date) AS year,
    EXTRACT(MONTH FROM forecast_date) AS month,
    EXTRACT(DAY FROM forecast_date) AS day,
    EXTRACT(DAYOFWEEK FROM forecast_date) AS day_of_week,
    FORMAT_DATE('%A', forecast_date) AS day_name
FROM {{ ref('curated_site_hourly') }}
