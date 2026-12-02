-- Q1 : site le moins cher et le moins carbone par GPU-heure, moyenne sur les 7 jours de prevision (scenarios A et B)
SELECT
    site_id,
    city,
    country,
    ROUND(AVG(cost_eur_per_gpu_hour), 4) AS avg_cost_eur_per_gpu_hour,
    ROUND(AVG(co2_a_g_per_gpu_hour), 1) AS avg_co2_a_g_per_gpu_hour,
    ROUND(AVG(co2_b_g_per_gpu_hour), 1) AS avg_co2_b_g_per_gpu_hour,
    ROUND(AVG(water_risk), 3) AS avg_water_risk
FROM {{ ref('fct_site_hourly') }}
GROUP BY site_id, city, country
ORDER BY avg_cost_eur_per_gpu_hour ASC