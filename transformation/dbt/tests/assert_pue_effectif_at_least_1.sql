SELECT *
FROM {{ ref('fct_site_hourly') }}
WHERE pue_effectif < 1.0
