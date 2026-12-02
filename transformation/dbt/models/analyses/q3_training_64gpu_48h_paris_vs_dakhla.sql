-- Q3 : Simulation entrainement 64 GPU H100 (0.7 kW/GPU = 44.8 kW IT) pendant 48h : Paris vs Dakhla
WITH window_48h AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY site_id ORDER BY forecast_time ASC) AS hour_rank
    FROM {{ ref('fct_site_hourly') }}
    WHERE site_id IN ('par-01', 'dkh-01')
)
SELECT
    site_id,
    city,
    country,
    ROUND(SUM(44.8 * pue_effectif), 2) AS total_kwh_48h,
    ROUND(SUM(44.8 * effective_kwh_cost_eur), 2) AS total_cost_eur_48h,
    ROUND(SUM(44.8 * effective_carbon_a_g_per_kwh) / 1000.0, 2) AS total_co2_kg_scenario_a,
    ROUND(SUM(44.8 * effective_carbon_b_g_per_kwh) / 1000.0, 2) AS total_co2_kg_scenario_b
FROM window_48h
WHERE hour_rank <= 48
GROUP BY site_id, city, country
