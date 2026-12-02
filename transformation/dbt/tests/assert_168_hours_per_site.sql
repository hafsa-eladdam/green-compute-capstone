SELECT
    site_id,
    COUNT(*) AS row_count
FROM {{ ref('fct_site_hourly') }}
GROUP BY site_id
HAVING COUNT(*) != 168
