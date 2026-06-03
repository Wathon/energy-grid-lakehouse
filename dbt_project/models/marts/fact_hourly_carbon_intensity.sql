-- Gold: the analytical fact table powering the dashboard.
-- One row per HOUR, marrying carbon intensity to the generation mix so we can
-- tell the decarbonisation story: "cleaner mix → lower intensity".
--
-- Materialized EXTERNAL → written as Parquet back into MinIO (s3://.../gold/),
-- then registered as a view in DuckDB. Evidence queries this file directly.

{{
    config(
        materialized = 'external',
        location = 's3://' ~ env_var('MINIO_BUCKET', 'energy-lakehouse') ~ '/gold/fact_hourly_carbon_intensity.parquet',
        format = 'parquet'
    )
}}

with carbon as (

    select
        date_trunc('hour', period_start) as hour_start,
        actual_gco2_per_kwh,
        forecast_gco2_per_kwh,
        intensity_index
    from {{ ref('stg_carbon_intensity') }}

),

-- Collapse the long fuel rows into one row per settlement period, with the
-- carbon-category shares side by side.
period_mix as (

    select
        period_start,
        date_trunc('hour', period_start) as hour_start,
        sum(generation_pct) filter (where fuel_category = 'renewable')                       as renewable_pct,
        sum(generation_pct) filter (where fuel_category in ('renewable', 'nuclear', 'biomass')) as low_carbon_pct,
        sum(generation_pct) filter (where fuel_category = 'fossil')                          as fossil_pct
    from {{ ref('stg_generation_mix') }}
    group by 1, 2

),

hourly_carbon as (

    select
        hour_start,
        avg(actual_gco2_per_kwh)   as avg_actual_intensity,
        avg(forecast_gco2_per_kwh) as avg_forecast_intensity,
        -- Most frequent index band within the hour.
        mode(intensity_index)      as intensity_index,
        count(*)                   as settlement_periods
    from carbon
    group by 1

),

hourly_mix as (

    select
        hour_start,
        avg(renewable_pct)  as renewable_pct,
        avg(low_carbon_pct) as low_carbon_pct,
        avg(fossil_pct)     as fossil_pct
    from period_mix
    group by 1

)

select
    c.hour_start,
    round(c.avg_actual_intensity, 1)   as avg_actual_intensity,
    round(c.avg_forecast_intensity, 1) as avg_forecast_intensity,
    c.intensity_index,
    round(m.renewable_pct, 2)          as renewable_pct,
    round(m.low_carbon_pct, 2)         as low_carbon_pct,
    round(m.fossil_pct, 2)             as fossil_pct,
    c.settlement_periods
from hourly_carbon c
left join hourly_mix m using (hour_start)
order by c.hour_start
