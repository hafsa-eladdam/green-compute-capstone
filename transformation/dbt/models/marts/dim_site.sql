SELECT
    {{ generate_surrogate_key(['site_id']) }} AS site_sk,
    {{ generate_surrogate_key(['country']) }} AS country_sk,
    site_id,
    city,
    country,
    latitude,
    longitude,
    gpu_capacity,
    gpu_available,
    latency_paris_ms,
    pue_nominal,
    thermal_threshold_c,
    water_stress_index,
    kwh_cost_eur,
    tariff_valid_from
FROM {{ ref('curated_sites') }}
