WITH latest_run AS (
    SELECT MAX(collected_at) AS max_collected_at
    FROM {{ source('landing', 'site_hourly_forecast') }}
)
SELECT DISTINCT
    f.run_id,
    f.collected_at,
    f.site_id,
    f.city,
    f.country,
    f.latitude,
    f.longitude,
    f.gpu_capacity,
    f.gpu_available,
    f.latency_paris_ms,
    f.pue_nominal,
    f.thermal_threshold_c,
    f.water_stress_index,
    f.kwh_cost_eur,
    f.tariff_valid_from,
    f.carbon_intensity_a_g_per_kwh,
    f.carbon_intensity_b_g_per_kwh,
    f.carbon_source,
    f.carbon_year
FROM {{ source('landing', 'site_hourly_forecast') }} f
INNER JOIN latest_run lr
    ON f.collected_at = lr.max_collected_at
