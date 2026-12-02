{% snapshot snap_sites %}

{{
    config(
      target_schema='snapshots',
      unique_key='site_id',
      strategy='check',
      check_cols=['gpu_capacity', 'kwh_cost_eur'],
      invalidate_hard_deletes=True
    )
}}

SELECT
    site_id,
    city,
    country,
    latitude,
    longitude,
    gpu_capacity,
    latency_paris_ms,
    pue_nominal,
    thermal_threshold_c,
    water_stress_index,
    kwh_cost_eur,
    tariff_valid_from,
    collected_at
FROM {{ ref('curated_sites') }}

{% endsnapshot %}
