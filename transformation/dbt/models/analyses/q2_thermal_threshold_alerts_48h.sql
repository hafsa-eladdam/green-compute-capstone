-- Q2 : Alertes de depassement de seuil thermique sur les prochaines 48h
SELECT
    site_id,
    city,
    country,
    COUNTIF(is_thermal_alert) AS thermal_alert_hours_48h,
    MAX(temperature_c) AS max_temp_48h_c
FROM (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY site_id ORDER BY forecast_time ASC) AS hour_rank
    FROM {{ ref('fct_site_hourly') }}
)
WHERE hour_rank <= 48
GROUP BY site_id, city, country
ORDER BY thermal_alert_hours_48h DESC
