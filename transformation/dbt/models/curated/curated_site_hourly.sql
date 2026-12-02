WITH latest_run AS (
    SELECT MAX(collected_at) AS max_collected_at
    FROM {{ source('landing', 'site_hourly_forecast') }}
),
base AS (
    SELECT
        f.*,
        ROUND(
            f.pue_nominal + GREATEST(0.0, (COALESCE(f.temperature_c, 22.0) - 22.0) * 0.015),
            4
        ) AS pue_effectif,
        (COALESCE(f.temperature_c, 0.0) >= f.thermal_threshold_c) AS is_thermal_alert,
        LEAST(100.0, ROUND(
            (COALESCE(f.solar_wm2, 0.0) / 1000.0) * 60.0 +
            (COALESCE(f.wind_kmh, 0.0) / 60.0) * 40.0,
            2
        )) AS renewable_potential_score
    FROM {{ source('landing', 'site_hourly_forecast') }} f
    INNER JOIN latest_run lr
        ON f.collected_at = lr.max_collected_at
)
SELECT
    {{ generate_surrogate_key(['site_id', 'forecast_time']) }} AS forecast_sk,
    run_id,
    collected_at,
    site_id,
    city,
    country,
    latitude,
    longitude,
    forecast_time,
    DATE(forecast_time) AS forecast_date,
    EXTRACT(HOUR FROM forecast_time) AS forecast_hour,
    temperature_c,
    solar_wm2,
    wind_kmh,
    gpu_capacity,
    gpu_available,
    latency_paris_ms,
    pue_nominal,
    pue_effectif,
    thermal_threshold_c,
    is_thermal_alert,
    water_stress_index,
    kwh_cost_eur,
    tariff_valid_from,
    carbon_intensity_a_g_per_kwh,
    carbon_intensity_b_g_per_kwh,
    renewable_potential_score,
    ROUND(pue_effectif * kwh_cost_eur, 5) AS effective_kwh_cost_eur,
    ROUND(pue_effectif * COALESCE(carbon_intensity_a_g_per_kwh, carbon_intensity_b_g_per_kwh), 3) AS effective_carbon_a_g_per_kwh,
    ROUND(pue_effectif * carbon_intensity_b_g_per_kwh, 3) AS effective_carbon_b_g_per_kwh,
    ROUND(0.7 * pue_effectif, 4) AS energy_kwh_per_gpu_hour,
    ROUND(0.7 * pue_effectif * kwh_cost_eur, 5) AS cost_eur_per_gpu_hour,
    ROUND(0.7 * pue_effectif * carbon_intensity_a_g_per_kwh, 3) AS co2_a_g_per_gpu_hour,
    ROUND(0.7 * pue_effectif * carbon_intensity_b_g_per_kwh, 3) AS co2_b_g_per_gpu_hour,
    ROUND(0.6 * water_stress_index + 0.4 * LEAST(1.0, GREATEST(0.0, (COALESCE(temperature_c, 25.0) - 25.0) / 15.0)), 4) AS water_risk
FROM base

