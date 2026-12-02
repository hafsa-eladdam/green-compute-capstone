SELECT DISTINCT
    {{ generate_surrogate_key(['country']) }} AS country_sk,
    country,
    MAX(carbon_intensity_a_g_per_kwh) AS carbon_intensity_a_g_per_kwh,
    MAX(carbon_intensity_b_g_per_kwh) AS carbon_intensity_b_g_per_kwh,
    MAX(carbon_source) AS carbon_source,
    MAX(carbon_year) AS carbon_year
FROM {{ ref('curated_sites') }}
GROUP BY country
