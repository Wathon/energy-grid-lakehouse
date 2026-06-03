-- Silver: clean, typed, de-duplicated carbon-intensity readings.
-- One row per 30-minute settlement period. Written as Parquet to MinIO silver/.

{{
    config(
        materialized = 'external',
        location = 's3://' ~ env_var('MINIO_BUCKET', 'energy-lakehouse') ~ '/silver/stg_carbon_intensity.parquet',
        format = 'parquet'
    )
}}

with source as (

    select * from {{ source('bronze', 'carbon_intensity') }}

),

renamed as (

    select
        cast(period_from as timestamp) as period_start,
        cast(period_to   as timestamp) as period_end,
        cast(forecast    as integer)   as forecast_gco2_per_kwh,
        cast(actual      as integer)   as actual_gco2_per_kwh,
        nullif(trim(intensity_index), '') as intensity_index
    from source
    where period_from is not null

)

-- The API occasionally re-publishes a settlement period (forecast → actual).
-- Keep the most complete record: prefer rows that already have an `actual`.
select *
from renamed
qualify row_number() over (
    partition by period_start
    order by case when actual_gco2_per_kwh is not null then 0 else 1 end, period_end
) = 1
