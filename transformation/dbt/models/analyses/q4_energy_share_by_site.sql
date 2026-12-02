-- Q4 : part de l'energie et du CO2 de chaque site dans le total (1 GPU actif en continu, 7 jours)
SELECT
    site_id,
    city,
    country,
    ROUND(SUM(0.7 * pue_effectif), 2) AS energy_kwh_7d,
    ROUND(100 * SUM(0.7 * pue_effectif)
        / SUM(SUM(0.7 * pue_effectif)) OVER (), 1) AS energy_share_pct,
    ROUND(100 * SUM(0.7 * effective_carbon_a_g_per_kwh)
        / SUM(SUM(0.7 * effective_carbon_a_g_per_kwh)) OVER (), 1) AS co2_share_a_pct,
    ROUND(100 * SUM(0.7 * effective_carbon_b_g_per_kwh)
        / SUM(SUM(0.7 * effective_carbon_b_g_per_kwh)) OVER (), 1) AS co2_share_b_pct
FROM {{ ref('fct_site_hourly') }}
GROUP BY site_id, city, country
ORDER BY energy_share_pct DESC